"""`/api/integrations/connections/messages`: which private messages about connections and publish
requests a person gets, and for an admin who gets the ones admins pick. The rules are
`core.connections.messages`. Open to anyone with Connections or Workflows, so it is reachable
where Connections is off."""

from __future__ import annotations

import uuid
from typing import Annotated

from daimon.adapters.web.caller import NOT_ALLOWED, WebCaller, current_caller, requires
from daimon.adapters.web.connections import asker_of, settled
from daimon.adapters.web.runtime import WebRuntime
from daimon.core.connections import messages
from daimon.core.connections.model import Actor, Done, Refused
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

_SHOWN = 20


async def _member(caller: Annotated[WebCaller, Depends(current_caller)]) -> WebCaller:
    """Anyone who has Connections or Workflows here: publish requests are messaged where
    Connections is off."""
    if not {"connections.use", "workflows.view"} & caller.capabilities:
        raise HTTPException(status_code=403, detail=NOT_ALLOWED)
    return caller


async def _manager(
    _member: Annotated[WebCaller, Depends(_member)],
    caller: Annotated[WebCaller, Depends(requires("integrations.manage"))],
) -> WebCaller:
    return caller


User = Annotated[WebCaller, Depends(_member)]
Manager = Annotated[WebCaller, Depends(_manager)]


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
        await settled(runtime, actor, action, outcome)
        return await shown(actor)

    @router.get("")
    async def mine(caller: User) -> Settings:  # pyright: ignore[reportUnusedFunction]
        return await shown(await asker_of(runtime, caller))

    @router.put("/{kind}")
    async def switch(kind: messages.Kind, body: Switch, caller: User) -> Settings:  # pyright: ignore[reportUnusedFunction]
        actor = await asker_of(runtime, caller)
        async with runtime.sessionmaker.begin() as db:
            done = await messages.turn(db, runtime.settings, actor, kind, on=body.on)
        return await settle(actor, f"messages_{'on' if body.on else 'off'}", done)

    @router.get("/{kind}/admins")
    async def admins(  # pyright: ignore[reportUnusedFunction]
        kind: messages.AdminKind, caller: Manager, q: Annotated[str, Query(max_length=100)] = ""
    ) -> list[Admin]:
        actor = await asker_of(runtime, caller)
        async with runtime.sessionmaker() as db:
            found = await messages.addable(db, actor, kind, query=q, limit=_SHOWN)
        return [Admin(id=a, name=n) for a, n in found]

    @router.put("/{kind}/people/{account_id}")
    async def pick(  # pyright: ignore[reportUnusedFunction]
        kind: messages.AdminKind, account_id: uuid.UUID, caller: Manager
    ) -> Settings:
        actor = await asker_of(runtime, caller)
        async with runtime.sessionmaker.begin() as db:
            done = await messages.pick(db, runtime.settings, actor, kind, account_id)
        return await settle(actor, "messages_pick", done)

    @router.delete("/{kind}/people/{account_id}")
    async def drop(  # pyright: ignore[reportUnusedFunction]
        kind: messages.AdminKind, account_id: uuid.UUID, caller: Manager
    ) -> Settings:
        actor = await asker_of(runtime, caller)
        async with runtime.sessionmaker.begin() as db:
            done = await messages.drop(db, actor, kind, account_id)
        return await settle(actor, "messages_drop", done)

    return router
