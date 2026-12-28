"""`/api/integrations/connections` and `/api/agents/{id}/shares`: connections, their shares and
who may use an agent from their coding tool.

Every rule lives in `daimon.core.connections`; a route works out who asks, calls it and maps
the outcome: done to the answer, a refusal to a status with the core's own words. No answer
holds a key: a saved key is only ever reported as saved.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from functools import partial
from typing import Annotated, Literal

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.web.admin_common import listed_agents, names_by_account
from daimon.adapters.web.agent_access import actor_of, call_deps, change_deps, edit_refusal
from daimon.adapters.web.caller import WebCaller, current_caller, requires
from daimon.adapters.web.faces import avatars_of
from daimon.adapters.web.routines import reachable_channels_of
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import agent_editing
from daimon.core.agent_editing import AgentEditError
from daimon.core.connections import approval, calls, connect, keys, manage, sign_in, views
from daimon.core.connections.access import on_the_team_in
from daimon.core.connections.connect_card import shown_of
from daimon.core.connections.declared import limits
from daimon.core.connections.manage import ConnectionStatus
from daimon.core.connections.model import (
    ADMIN_ONLY,
    GONE,
    NOT_YOURS,
    Actor,
    Audience,
    Done,
    Level,
    Outcome,
    Person,
    Refused,
    SignIn,
    ToolKind,
    power_refusal,
    rules_over,
    shown_address,
    shown_host,
)
from daimon.core.connections.own_app import hub_address
from daimon.core.connections.review import INSTRUCTIONS, level_of
from daimon.core.credential_requests import read_button_value
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.panel_audit import record_panel_write
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE
from daimon.core.stores import connections as store
from daimon.core.stores import tenants as tenants_store
from daimon.core.stores.connections import ConnectionRow, ShareRow
from daimon.core.stores.platform_names import account_names, get_channel_names
from daimon.core.stores.spaces import space_ids
from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel

User = Annotated[WebCaller, Depends(requires("connections.use"))]


_CALLS_SHOWN = 50
_PEOPLE_SHOWN = 50
UNSEEN_CHANNEL = "A channel you can't see"
NOT_YOURS_TO_PICK = "Pick the channels from the list. Another one is not a channel you can see."
_SOMEONE = "Someone"
_DELETED_SPACE = "Deleted Space"


class Ref(BaseModel):
    id: str
    name: str


class Share(BaseModel):
    id: str
    audience: Audience
    person: Ref | None
    space: Ref | None


class Tool(BaseModel):
    """A tool, or the server's instructions (`instructions`), with the level it has: what an
    admin set for its name, else the default for what it does (`default`)."""

    name: str
    description: str
    kind: ToolKind
    level: Level
    default: bool
    instructions: bool
    highest: Level
    chat_only: bool


class Skill(BaseModel):
    uri: str
    name: str


class Knowledge(BaseModel):
    uri: str
    name: str


class Held(BaseModel):
    id: str
    name: str
    avatar: str | None


class Row(BaseModel):
    """`spaces_only`: only a Space can have it, never everyone or one person. `everyone` and
    `spaces` are who has it among what the reader may know: every share for who manages it, else
    the ones that give it to them. `needs_yes`: the reader has yet to say yes to it, and
    `shared_by` is who added it then."""

    id: str
    name: str
    host: str
    sign_in: SignIn
    paused: bool
    preapproved: bool
    status: ConnectionStatus
    shares: list[Share]
    spaces_only: bool
    everyone: bool
    spaces: list[Ref]
    added_by: Ref | None
    mine: bool
    needs_yes: bool
    shared_by: str


class Listing(BaseModel):
    connections: list[Row]
    hub_address: str | None


class Can(BaseModel):
    """`admin`: decide for everyone (tool levels, no question first), for an admin and whoever
    added it; `stop`: take back the reader's own yes; `remove`: `manage.remove_refusal`."""

    edit: bool
    resume: bool
    stop: bool
    outside: bool
    admin: bool
    remove: bool


class Connection(Row):
    url: str | None
    created_at: datetime
    has_key: bool
    signed_in: bool
    outside: bool
    only_in: list[Ref] | None
    tools: list[Tool]
    skill_list: list[Skill]
    knowledge: list[Knowledge]
    can: Can
    note: str | None


class Call(BaseModel):
    id: str
    at: datetime
    person: Ref | None
    agent: Held | None
    tool: str
    outcome: Literal["ran", "refused"]
    reason: str | None


class Options(BaseModel):
    people: list[Ref]
    spaces: list[Ref]
    everyone: bool


class AgentShares(BaseModel):
    shares: list[Share]
    refusal: str | None


class NewBody(BaseModel):
    name: str
    url: str


class KeyBody(BaseModel):
    key: str


class ShareBody(BaseModel):
    audience: Audience
    person_id: uuid.UUID | None = None
    space_id: uuid.UUID | None = None


class ToolsBody(BaseModel):
    levels: dict[str, Level]


class OutsideBody(BaseModel):
    outside: bool


class ChannelsBody(BaseModel):
    """The channels it is kept to, or null for anywhere. An empty list is no channel."""

    channels: list[str] | None


class PreapprovedBody(BaseModel):
    preapproved: bool


class Link(BaseModel):
    link: str


class AskedButton(BaseModel):
    label: str
    choice: str | None


class Asked(BaseModel):
    """A person's own request card from a chat that shows none. `needs` is what its press takes,
    `chat` the web chat that goes on after it."""

    headline: str
    facts: list[str]
    buttons: list[AskedButton]
    needs: Literal["key", "sign_in"] | None
    chat: str | None


class PressBody(BaseModel):
    choice: str | None = None
    key: str | None = None


class Pressed(BaseModel):
    link: str | None


def _status(text: str) -> int:
    """A refusal's status: gone is 404, one that names who may act 403, the rest a request to
    change what was sent."""
    if text == GONE:
        return 404
    return 403 if text in (NOT_YOURS, ADMIN_ONLY) else 422


def _refusal(text: str) -> HTTPException:
    return HTTPException(status_code=_status(text), detail=text)


async def asker_of(runtime: WebRuntime, caller: WebCaller) -> Actor:
    """Who asks, read fresh for this request: an admin holds `integrations.manage`; `team` says
    a non-admin is on the team, not a guest."""
    admin = "integrations.manage" in caller.capabilities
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
        team = admin or await on_the_team_in(db, person)
    return Actor(person, admin=admin, team=team)


async def settled(runtime: WebRuntime, actor: Actor, action: str, outcome: Outcome) -> Done:
    """Record the write, then answer a refusal as its status. `action` is a fixed code."""
    result = "refused" if isinstance(outcome, Refused) else "done"
    await record_panel_write(
        runtime.sessionmaker,
        tenant_id=actor.person.tenant_id,
        platform=actor.person.platform,
        platform_user_id=actor.person.platform_user_id,
        op="connection_change",
        outcome="denied" if result == "refused" else "allowed",
        reason=f"{action}:{result}",
    )
    if isinstance(outcome, Refused):
        raise _refusal(outcome.text)
    return outcome


def _bare(text: str) -> str:
    """A card's words without the emoji they start with in chat."""
    return re.sub(r"^\W+", "", text)


def _agent_name(agent: BetaManagedAgentsAgent) -> str:
    return str(agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name)


class _Names:
    """Who and what a share or a row names, read once per request."""

    def __init__(self, people: dict[uuid.UUID, str], spaces: dict[uuid.UUID, str]) -> None:
        self.people, self.spaces = people, spaces

    def person(self, account_id: uuid.UUID | None) -> Ref | None:
        if account_id is None:
            return None
        return Ref(id=str(account_id), name=self.people.get(account_id, _SOMEONE))

    def share(self, row: ShareRow) -> Share:
        person = self.person(row.person_id) if row.audience == "person" else None
        space = (
            Ref(id=str(row.space_id), name=self.spaces.get(row.space_id, _DELETED_SPACE))
            if row.audience == "space" and row.space_id is not None
            else None
        )
        return Share(id=str(row.id), audience=row.audience, person=person, space=space)

    def row(self, entry: views.Entry) -> Row:
        conn = entry.connection
        return Row(
            id=str(conn.id),
            name=conn.name,
            host=shown_host(conn),
            sign_in=conn.sign_in,
            paused=conn.paused,
            preapproved=conn.preapproved,
            status=entry.status,
            shares=[self.share(s) for s in entry.shares],
            spaces_only=conn.kept_to_spaces,
            everyone=any(s.audience == "everyone" for s in entry.via),
            spaces=[space for s in entry.via if (space := self.share(s).space) is not None],
            added_by=self.person(conn.added_by),
            mine=entry.mine,
            needs_yes=entry.needs_yes,
            shared_by=entry.shared_by,
        )


def connections_router(runtime: WebRuntime) -> APIRouter:
    """The routes. The rules of a share need the agents client, so the deps are built on first use
    and a route that needs them answers 503 where this process reads none."""
    router = APIRouter()

    deps = partial(call_deps, runtime)
    base = "/api/integrations/connections"

    asker, settle = partial(asker_of, runtime), partial(settled, runtime)

    async def names(tenant_id: uuid.UUID, *accounts: uuid.UUID | None) -> _Names:
        """The names of the people the answer mentions: those who joined the web app by the
        name they gave, the rest by the name chat knows them by."""
        async with runtime.sessionmaker() as db:
            people = await names_by_account(db, tenant_id)
            people.update(
                await account_names(
                    db,
                    tenant_id=tenant_id,
                    account_ids={a for a in accounts if a is not None and a not in people},
                )
            )
            named = (await space_ids(db, tenant_id=tenant_id)).named
        return _Names(people, {id_: label for label, id_ in named.items()})

    async def offered_to(caller: WebCaller) -> dict[str, str]:
        """The channels the picker offers this person, by id."""
        async with runtime.sessionmaker() as db:
            tenant = await tenants_store.get_tenant(db, caller.person.tenant_id)
            return await reachable_channels_of(
                runtime, db, caller, tenant.platform if tenant is not None else ""
            )

    async def limit_of(caller: WebCaller, actor: Actor, conn: ConnectionRow) -> list[Ref] | None:
        """The channels it is kept to, for who rules it; null is anywhere. An admin sees every
        name, anyone else only the names of the channels they could pick themselves."""
        if conn.only_in is None or not rules_over(actor, conn):
            return None
        seen = None if actor.admin else await offered_to(caller)
        async with runtime.sessionmaker() as db:
            tenant = await tenants_store.get_tenant(db, actor.person.tenant_id)
            named = await get_channel_names(
                db,
                tenant_id=actor.person.tenant_id,
                platform=tenant.platform if tenant is not None else "",
                channel_ids=conn.only_in,
            )
        return [
            Ref(id=c, name=named.get(c, c) if seen is None or c in seen else UNSEEN_CHANNEL)
            for c in conn.only_in
        ]

    async def connection_doc(
        caller: WebCaller, actor: Actor, connection_id: uuid.UUID
    ) -> Connection:
        found = await views.detail(deps(), actor, connection_id)
        if found is None:
            raise HTTPException(status_code=404, detail=GONE)
        tenant_id = actor.person.tenant_id
        conn = found.entry.connection
        declared = limits(deps().upstream.identity, conn)
        known = await names(tenant_id, conn.added_by, *(s.person_id for s in found.entry.shares))
        async with runtime.sessionmaker() as db:
            set_by_admin = {
                t.name: t.level is not None
                for t in await store.list_tools(db, tenant_id=tenant_id, connection_id=conn.id)
            }
        tools = [
            Tool(
                name=t.name,
                description=str(t.snapshot.get("description") or ""),
                kind=t.kind,
                level=level_of(t),
                default=not set_by_admin.get(t.name, False),
                instructions=t.name == INSTRUCTIONS,
                highest=limit.highest if (limit := declared.get(t.name)) else "full",
                chat_only=bool(limit and limit.chat_only),
            )
            for t in found.tools
        ]
        return Connection(
            **known.row(found.entry).model_dump(),
            url=shown_address(actor, conn),
            created_at=conn.created_at,
            has_key=conn.key_ciphertext is not None,
            signed_in=found.signed_in,
            outside=conn.outside,
            only_in=await limit_of(caller, actor, found.entry.connection),
            tools=tools,
            skill_list=[Skill(uri=s.uri, name=s.name) for s in found.skills],
            knowledge=[Knowledge(uri=address, name=name) for name, address in found.knowledge],
            can=Can(
                edit=found.can_edit,
                resume=found.can_resume,
                stop=found.can_stop,
                outside=rules_over(actor, conn) and not conn.kept_to_spaces and not conn.withdrawn,
                admin=found.can_set_tools,
                remove=manage.remove_refusal(actor, conn) is None,
            ),
            note=found.note,
        )

    async def editable(caller: WebCaller, agent_id: str) -> BetaManagedAgentsAgent:
        """The agent, if this person may change it: the core does not ask."""
        try:
            return await agent_editing.load_editable_agent(
                change_deps(runtime).edit, actor=actor_of(caller), ma_agent_id=agent_id
            )
        except AgentEditError as exc:
            raise edit_refusal(exc) from exc

    async def shared(actor: Actor, done: Done) -> Share:
        """The share a change made."""
        assert done.share is not None, "a share makes one"
        return (await names(actor.person.tenant_id, done.share.person_id)).share(done.share)

    @router.get(base)
    async def listing(caller: User) -> Listing:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        entries = await views.listing(runtime.sessionmaker, actor, now=runtime.now())
        known = await names(
            actor.person.tenant_id,
            *(e.connection.added_by for e in entries),
            *(s.person_id for e in entries for s in e.shares),
        )
        return Listing(
            connections=[known.row(e) for e in entries],
            hub_address=hub_address(deps().settings, actor.person.platform),
        )

    @router.post(base, status_code=201)
    async def add(body: NewBody, caller: User) -> Connection:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        done = await settle(
            actor, "add", await connect.add_alone(deps(), actor, url=body.url, name=body.name)
        )
        assert isinstance(done, Done) and done.connection is not None, "an add makes a connection"
        return await connection_doc(caller, actor, done.connection.id)

    @router.get(f"{base}/asked/{{request_id}}")
    async def asked(request_id: uuid.UUID, caller: User) -> Asked:  # pyright: ignore[reportUnusedFunction]
        found = await connect.opened(deps(), await asker(caller), request_id)
        if found is None:
            raise HTTPException(status_code=404, detail=NO_LONGER_VALID_MESSAGE)
        row, card = found
        shown = shown_of(row)
        chat = row.origin_thread_id or ""
        facts = [*card.facts, *([card.footer] if card.footer and not card.buttons else [])]
        return Asked(
            headline=_bare(card.headline),
            facts=["Use the newer link in your chat."] if card.state == "replaced" else facts,
            buttons=[
                AskedButton(
                    label=_bare(button.label), choice=read_button_value(button.custom_id or "")[1]
                )
                for button in card.buttons
            ],
            needs=None if shown is None else shown.needs,
            chat=chat.removeprefix("web:") if chat.startswith("web:") else None,
        )

    @router.post(f"{base}/asked/{{request_id}}")
    async def press(request_id: uuid.UUID, body: PressBody, caller: User) -> Pressed:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        found = await connect.opened(deps(), actor, request_id)
        if found is None:
            raise HTTPException(status_code=404, detail=NO_LONGER_VALID_MESSAGE)
        step = await connect.press(deps(), actor, found[0].token, choice=body.choice, key=body.key)
        text = "Enter the key." if step.kind == "form" else step.text
        await settle(actor, "connect", Refused(text) if text else Done())
        return Pressed(link=step.link)

    @router.get(f"{base}/calls")
    async def recent_calls(  # pyright: ignore[reportUnusedFunction]
        caller: User,
        connection: uuid.UUID | None = None,
        person: uuid.UUID | None = None,
    ) -> list[Call]:
        """The record of one connection for who rules it, of all for an admin."""
        tenant_id = caller.person.tenant_id
        actor = await asker(caller)
        conn = None
        if connection is not None:
            async with runtime.sessionmaker() as db:
                conn = await store.get_connection(db, tenant_id=tenant_id, connection_id=connection)
            if conn is None:
                return []
            if (refused := power_refusal(actor, conn)) is not None:
                raise _refusal(refused.text)
        elif not actor.admin:
            raise _refusal(ADMIN_ONLY)
        found = await calls.recent(
            runtime.sessionmaker,
            actor.person,
            deps=runtime.call_deps,
            connection=conn,
            account_id=person,
            limit=_CALLS_SHOWN,
        )
        known = await names(tenant_id, *(c.account_id for c in found))
        by_id = {
            derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=a.id): a
            for a in await listed_agents(runtime, tenant_id)
        }
        faces = await avatars_of(runtime, tenant_id, list(by_id.values()))
        agent_names = {id_: _agent_name(a) for id_, a in by_id.items()}
        out: list[Call] = []
        for c in found:
            agent = by_id.get(c.agent_id) if c.agent_id else None
            who = known.person(c.account_id)
            out.append(
                Call(
                    id=str(c.id),
                    at=c.at,
                    # An agent's use nobody asked for has no person; a use with neither is one
                    # whose person is no longer known.
                    person=who or (None if c.agent_id else Ref(id="", name=_SOMEONE)),
                    agent=None
                    if c.agent_id is None
                    else Held(
                        id=agent.id if agent else "",
                        name=str(calls.agent_label(c.agent_id, agent_names)),
                        avatar=faces.get(agent.id) if agent else None,
                    ),
                    tool=c.tool,
                    outcome="ran" if c.ran else "refused",
                    reason=c.why,
                )
            )
        return out

    @router.get(f"{base}/channels")
    async def channel_options(caller: User) -> list[Ref]:  # pyright: ignore[reportUnusedFunction]
        """The channels the reader could keep a connection to."""
        return [Ref(id=id_, name=name) for id_, name in (await offered_to(caller)).items()]

    @router.get(f"{base}/audience")
    async def audience(caller: User, q: str = "") -> Options:  # pyright: ignore[reportUnusedFunction]
        found = await views.audience_options(
            runtime.sessionmaker,
            await asker(caller),
            query=q,
            limit=_PEOPLE_SHOWN,
            now=runtime.now(),
        )
        return Options(
            people=[Ref(id=str(id_), name=name) for id_, name in found.people],
            spaces=[Ref(id=str(id_), name=name) for id_, name in found.spaces],
            everyone=found.everyone,
        )

    @router.get(f"{base}/{{connection_id}}")
    async def one(connection_id: uuid.UUID, caller: User) -> Connection:  # pyright: ignore[reportUnusedFunction]
        return await connection_doc(caller, await asker(caller), connection_id)

    @router.delete(f"{base}/{{connection_id}}", status_code=204)
    async def remove(connection_id: uuid.UUID, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        await settle(actor, "remove", await manage.remove(deps().changes, actor, connection_id))
        return Response(status_code=204)

    @router.put(f"{base}/{{connection_id}}/key", status_code=204)
    async def save_key(connection_id: uuid.UUID, body: KeyBody, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        await settle(actor, "key", await keys.set_key(deps(), actor, connection_id, body.key))
        return Response(status_code=204)

    @router.post(f"{base}/{{connection_id}}/pause")
    async def pause(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, caller: User
    ) -> Connection:
        actor = await asker(caller)
        await settle(actor, "pause", await manage.pause(deps().changes, actor, connection_id))
        return await connection_doc(caller, actor, connection_id)

    @router.post(f"{base}/{{connection_id}}/resume")
    async def resume(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, caller: User
    ) -> Connection:
        actor = await asker(caller)
        await settle(actor, "resume", await manage.resume(deps().changes, actor, connection_id))
        return await connection_doc(caller, actor, connection_id)

    @router.post(f"{base}/{{connection_id}}/shares")
    async def share(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: ShareBody, caller: User
    ) -> Share:
        actor = await asker(caller)
        done = await settle(
            actor,
            "share",
            await manage.share(
                deps().changes,
                actor,
                connection_id,
                audience=body.audience,
                person_id=body.person_id,
                space_id=body.space_id,
            ),
        )
        return await shared(actor, done)

    @router.delete(f"{base}/{{connection_id}}/shares/{{share_id}}", status_code=204)
    async def unshare(connection_id: uuid.UUID, share_id: uuid.UUID, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        await settle(actor, "unshare", await manage.unshare(deps().changes, actor, share_id))
        return Response(status_code=204)

    @router.post(f"{base}/{{connection_id}}/sign-in")
    async def start_sign_in(connection_id: uuid.UUID, caller: User) -> Link:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        link = await sign_in.start_sign_in(deps(), actor, connection_id)
        await settle(actor, "sign_in", link if isinstance(link, Refused) else Done())
        assert isinstance(link, str), "a refusal was raised"
        return Link(link=link)

    @router.delete(f"{base}/{{connection_id}}/sign-in", status_code=204)
    async def end_sign_in(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, caller: Annotated[WebCaller, Depends(current_caller)]
    ) -> Response:
        """Only the caller's own sign-in ends, so this works with Connections off too: the
        profile lists it either way."""
        actor = await asker(caller)
        await sign_in.end_sign_in(runtime.sessionmaker, actor.person, connection_id)
        await settle(actor, "sign_out", Done())
        return Response(status_code=204)

    @router.post(f"{base}/{{connection_id}}/approval")
    async def use_it(connection_id: uuid.UUID, caller: User) -> Connection:  # pyright: ignore[reportUnusedFunction]
        """The reader's own yes, at their first use."""
        actor = await asker(caller)
        outcome = await approval.approve(
            runtime.sessionmaker, actor.person, connection_id, now=runtime.now()
        )
        await settle(actor, "approve", outcome)
        return await connection_doc(caller, actor, connection_id)

    @router.delete(f"{base}/{{connection_id}}/approval")
    async def stop_using(connection_id: uuid.UUID, caller: User) -> Connection:  # pyright: ignore[reportUnusedFunction]
        """The reader takes their own yes back: the next use asks again."""
        actor = await asker(caller)
        outcome = await approval.stop(
            runtime.sessionmaker, actor.person, connection_id, now=runtime.now()
        )
        await settle(actor, "stop", outcome)
        return await connection_doc(caller, actor, connection_id)

    @router.put(f"{base}/{{connection_id}}/preapproved")
    async def set_preapproved(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: PreapprovedBody, caller: User
    ) -> Connection:
        actor = await asker(caller)
        await settle(
            actor,
            "preapproved",
            await manage.set_preapproved(
                deps().changes, actor, connection_id, preapproved=body.preapproved
            ),
        )
        return await connection_doc(caller, actor, connection_id)

    @router.put(f"{base}/{{connection_id}}/tools")
    async def set_tools(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: ToolsBody, caller: User
    ) -> Connection:
        """Levels by tool name, all or nothing."""
        actor = await asker(caller)
        async with runtime.sessionmaker() as db:
            conn = await store.get_connection(
                db, tenant_id=caller.person.tenant_id, connection_id=connection_id
            )
        listed = () if conn is None else await calls.own_listing(deps(), actor.person, conn)
        changed = await manage.set_tools(
            deps().changes, actor, connection_id, body.levels, listed=listed
        )
        await settle(actor, "tool", changed)
        return await connection_doc(caller, actor, connection_id)

    @router.put(f"{base}/{{connection_id}}/outside")
    async def set_outside(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: OutsideBody, caller: User
    ) -> Connection:
        actor = await asker(caller)
        await settle(
            actor,
            "outside",
            await manage.set_outside(deps().changes, actor, connection_id, outside=body.outside),
        )
        return await connection_doc(caller, actor, connection_id)

    @router.put(f"{base}/{{connection_id}}/channels")
    async def set_channels(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: ChannelsBody, caller: User
    ) -> Connection:
        actor = await asker(caller)
        async with runtime.sessionmaker() as db:
            conn = await store.get_connection(
                db, tenant_id=actor.person.tenant_id, connection_id=connection_id
            )
        if conn is not None and rules_over(actor, conn) and body.channels is not None:
            allowed = {*await offered_to(caller), *(conn.only_in or ())}
            if any(each not in allowed for each in body.channels):
                await settle(actor, "channels", Refused(NOT_YOURS_TO_PICK))
        await settle(
            actor,
            "channels",
            await manage.set_only_in(deps().changes, actor, connection_id, channels=body.channels),
        )
        return await connection_doc(caller, actor, connection_id)

    @router.get("/api/agents/{agent_id}/shares")
    async def agent_shares(agent_id: str, caller: User) -> AgentShares:  # pyright: ignore[reportUnusedFunction]
        agent = await editable(caller, agent_id)
        tenant_id = caller.person.tenant_id
        found = await views.agent_shares(runtime.sessionmaker, tenant_id, agent)
        known = await names(tenant_id)
        return AgentShares(shares=[known.share(s) for s in found.shares], refusal=found.refusal)

    @router.post("/api/agents/{agent_id}/shares")
    async def share_agent(agent_id: str, body: ShareBody, caller: User) -> Share:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        agent = await editable(caller, agent_id)
        done = await settle(
            actor,
            "share_agent",
            await manage.share_agent(
                deps().changes,
                actor,
                agent,
                audience=body.audience,
                person_id=body.person_id,
                space_id=body.space_id,
            ),
        )
        return await shared(actor, done)

    @router.delete("/api/agents/{agent_id}/shares/{share_id}", status_code=204)
    async def unshare_agent(agent_id: str, share_id: uuid.UUID, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        agent = await editable(caller, agent_id)
        await settle(
            actor,
            "unshare_agent",
            await manage.unshare_agent(deps().changes, actor, agent, share_id),
        )
        return Response(status_code=204)

    return router
