"""`/api/integrations/connections` and `/api/agents/{id}/shares`: connections, their shares and
requests, and who may use an agent from their coding tool.

Every rule lives in `daimon.core.connections`; a route works out who asks, calls it and maps
the outcome: done to the answer, waiting for an admin to 202, a refusal to a status with the
core's own words. No answer holds a key: a saved key is only ever reported as saved.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping, Sequence
from datetime import datetime
from functools import cache
from typing import Annotated, Literal

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.web.admin_common import listed_agents, names_by_account
from daimon.adapters.web.agent_access import actor_of, agents_client, change_deps, edit_refusal
from daimon.adapters.web.caller import WebCaller, current_caller, requires
from daimon.adapters.web.faces import avatars_of
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import agent_editing
from daimon.core.agent_editing import AgentEditError
from daimon.core.connections import calls, connect, inbox, keys, requests, review, views
from daimon.core.connections import deps as connection_deps
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.connect_card import shown_of
from daimon.core.connections.declared import Limit, limits
from daimon.core.connections.model import (
    ADMIN_ONLY,
    GONE,
    NOT_YOURS,
    Actor,
    Audience,
    Decided,
    Done,
    Level,
    Outcome,
    Person,
    Refused,
    SignIn,
    SkillsMode,
    ToolKind,
    Waiting,
    shown_address,
    shown_host,
)
from daimon.core.connections.requests import ConnectionStatus
from daimon.core.connections.upstream import Refused as Unreached
from daimon.core.credential_requests import read_button_value
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.panel_audit import record_panel_write
from daimon.core.posted_controls import NO_LONGER_VALID_MESSAGE
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores import tenants as tenants_store
from daimon.core.stores.connection_requests import RequestKind
from daimon.core.stores.connections import ConnectionToolRow, ShareRow
from daimon.core.stores.platform_names import account_names
from daimon.core.stores.spaces import space_ids
from fastapi import APIRouter, Depends, HTTPException, Response
from pydantic import BaseModel

User = Annotated[WebCaller, Depends(requires("connections.use"))]


async def _manager(
    _member: User, caller: Annotated[WebCaller, Depends(requires("integrations.manage"))]
) -> WebCaller:
    return caller


#: An admin of a workspace where Connections is on: the feature gates admins too.
Manager = Annotated[WebCaller, Depends(_manager)]

_CALLS_SHOWN = 50
_PEOPLE_SHOWN = 50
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
    state: Literal["pending", "approved"]


class Tool(BaseModel):
    """One wording of a tool, or the server's instructions (`instructions`). `level` is null
    while it waits for an admin; `suggested` is then the level an approval gives it."""

    name: str
    digest: str
    description: str
    kind: ToolKind
    level: Level | None
    suggested: Level | None
    instructions: bool
    highest: Level
    chat_only: bool


def _tool(
    row: ConnectionToolRow, rows: Sequence[ConnectionToolRow], found: Mapping[str, Limit]
) -> Tool:
    """`highest` is the most an admin may give it (a tool that always asks a person stops at
    ask first, and so does what an approval proposes); `chat_only`, that it never runs from an
    app."""
    limit = found.get(row.name)
    highest = limit.highest if limit else "full"
    return Tool(
        name=row.name,
        digest=row.digest,
        description=str(row.snapshot.get("description") or ""),
        kind=row.kind,
        level=row.level,
        suggested=review.strictest([review.proposed(row, rows), highest])
        if row.level is None
        else None,
        instructions=row.name == review.INSTRUCTIONS,
        highest=highest,
        chat_only=bool(limit and limit.chat_only),
    )


class Skill(BaseModel):
    uri: str
    name: str
    digest: str
    state: Literal["waiting", "approved"]


class Knowledge(BaseModel):
    uri: str
    name: str


class Held(BaseModel):
    id: str
    name: str
    avatar: str | None


class Row(BaseModel):
    """`spaces_only`: only a Space can have it, never everyone or one person. `everyone` and
    `spaces` are who has it among what the reader may know: every approved share for who manages
    it, else the ones that give it to them."""

    id: str
    name: str
    host: str
    sign_in: SignIn
    paused: bool
    status: ConnectionStatus
    shares: list[Share]
    spaces_only: bool
    everyone: bool
    spaces: list[Ref]
    added_by: Ref | None
    mine: bool


class Listing(BaseModel):
    connections: list[Row]
    pending: int
    hub_address: str | None


class Can(BaseModel):
    edit: bool
    resume: bool
    review: bool
    outside: bool


class Connection(Row):
    url: str | None
    skills: SkillsMode
    created_at: datetime
    has_key: bool
    signed_in: bool
    outside: bool
    tools: list[Tool]
    skill_list: list[Skill]
    knowledge: list[Knowledge]
    can: Can
    note: str | None


class Mentioned(BaseModel):
    id: str
    name: str
    host: str


class Request(BaseModel):
    id: str
    kind: RequestKind
    connection: Mentioned | None
    agent: Ref | None
    requested_by: Ref | None
    created_at: datetime
    detail: str
    first_share: bool
    digests: list[str]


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


class AgentShares(BaseModel):
    shares: list[Share]
    refusal: str | None


class NewBody(BaseModel):
    name: str
    url: str


class PatchBody(BaseModel):
    skills: SkillsMode | None = None


class KeyBody(BaseModel):
    key: str


class ShareBody(BaseModel):
    audience: Audience
    person_id: uuid.UUID | None = None
    space_id: uuid.UUID | None = None
    seen: list[str] = []


class DecisionBody(BaseModel):
    """`seen` is the digest of each wording and skill the admin was shown; `levels` the level
    picked for tools an approval gives."""

    approve: bool
    skills: SkillsMode | None = None
    levels: dict[str, Level] = {}
    seen: list[str] = []


class ToolBody(BaseModel):
    level: Level
    seen: list[str] = []


class ToolsBody(BaseModel):
    levels: dict[str, Level]
    seen: list[str] = []


class OutsideBody(BaseModel):
    outside: bool


class SkillBody(BaseModel):
    state: Literal["approved"]
    digest: str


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
    """A refusal's status: gone is 404, a list that changed since it was shown 409, one that
    names who may act 403, the rest a request to change what was sent."""
    if text == GONE:
        return 404
    if text == requests.CHANGED:
        return 409
    return 403 if text in (NOT_YOURS, ADMIN_ONLY) else 422


def _refusal(text: str) -> HTTPException:
    return HTTPException(status_code=_status(text), detail=text)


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
        return Share(
            id=str(row.id), audience=row.audience, person=person, space=space, state=row.state
        )

    def row(self, entry: views.Entry) -> Row:
        conn = entry.connection
        return Row(
            id=str(conn.id),
            name=conn.name,
            host=shown_host(conn),
            sign_in=conn.sign_in,
            paused=conn.paused,
            status=entry.status,
            shares=[self.share(s) for s in entry.shares],
            spaces_only=conn.kept_to_spaces,
            everyone=any(s.audience == "everyone" for s in entry.via),
            spaces=[space for s in entry.via if (space := self.share(s).space) is not None],
            added_by=self.person(conn.added_by),
            mine=entry.mine,
        )


def connections_router(runtime: WebRuntime) -> APIRouter:
    """The routes. The rules of a share need the agents client, so the deps are built on first use
    and a route that needs them answers 503 where this process reads none."""
    router = APIRouter()

    @cache
    def deps() -> CallDeps:
        return runtime.connections or connection_deps.build(
            sessions=runtime.sessionmaker,
            client=agents_client(runtime),
            fernet=runtime.fernet,
            settings=runtime.settings,
        )

    base = "/api/integrations/connections"

    async def asker(caller: WebCaller) -> Actor:
        """Who asks, read fresh for this request: an admin holds `integrations.manage`."""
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

    async def settle(
        actor: Actor, action: str, outcome: Outcome | Decided
    ) -> Done | Waiting | Decided:
        """Record the write, then answer a refusal as its status. `action` is a fixed code."""
        result = (
            "refused"
            if isinstance(outcome, Refused)
            else "waiting"
            if isinstance(outcome, Waiting)
            else "done"
        )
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

    async def connection_doc(actor: Actor, connection_id: uuid.UUID) -> Connection:
        found = await views.detail(deps(), actor, connection_id)
        if found is None:
            raise HTTPException(status_code=404, detail=GONE)
        tenant_id = actor.person.tenant_id
        conn = found.entry.connection
        declared = limits(deps().upstream.identity, conn)
        known = await names(tenant_id, conn.added_by, *(s.person_id for s in found.entry.shares))
        return Connection(
            **known.row(found.entry).model_dump(),
            url=shown_address(actor, conn),
            skills=conn.skills,
            created_at=conn.created_at,
            has_key=conn.key_ciphertext is not None,
            signed_in=found.signed_in,
            outside=conn.outside,
            tools=[_tool(t, found.tools, declared) for t in found.tools],
            skill_list=[
                Skill(uri=s.uri, name=s.name, digest=s.digest, state=s.state) for s in found.skills
            ],
            knowledge=[Knowledge(uri=address, name=name) for name, address in found.knowledge],
            can=Can(
                edit=found.can_edit,
                resume=found.can_resume,
                review=found.can_review,
                outside=actor.admin and not conn.kept_to_spaces and not conn.withdrawn,
            ),
            note=found.note,
        )

    async def share_doc(actor: Actor, share_id: uuid.UUID | None) -> Share:
        async with runtime.sessionmaker() as db:
            row = (
                await store.get_share(db, tenant_id=actor.person.tenant_id, share_id=share_id)
                if share_id is not None
                else None
            )
        if row is None:
            raise HTTPException(status_code=404, detail="This share is gone. Nothing changed.")
        return (await names(actor.person.tenant_id, row.person_id)).share(row)

    async def editable(caller: WebCaller, agent_id: str) -> BetaManagedAgentsAgent:
        """The agent, if this person may change it: the core does not ask."""
        try:
            return await agent_editing.load_editable_agent(
                change_deps(runtime).edit, actor=actor_of(caller), ma_agent_id=agent_id
            )
        except AgentEditError as exc:
            raise edit_refusal(exc) from exc

    async def _shared(actor: Actor, done: Done | Waiting | Decided, response: Response) -> Share:
        """The share a change made or asked for; 202 when an admin has yet to decide."""
        if isinstance(done, Waiting):
            response.status_code = 202
            return await share_doc(actor, done.request.share_id)
        assert isinstance(done, Done), "a share is done or waiting"
        return (
            (await names(actor.person.tenant_id, done.share.person_id)).share(done.share)
            if done.share
            else await share_doc(actor, None)
        )

    @router.get(base)
    async def listing(caller: User) -> Listing:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        entries = await views.listing(runtime.sessionmaker, actor, now=runtime.now())
        known = await names(
            actor.person.tenant_id,
            *(e.connection.added_by for e in entries),
            *(s.person_id for e in entries for s in e.shares),
        )
        pending = 0
        if actor.admin:
            async with runtime.sessionmaker() as db:
                pending = await queue.count_pending(db, tenant_id=actor.person.tenant_id)
        return Listing(
            connections=[known.row(e) for e in entries],
            pending=pending,
            hub_address=connection_deps.hub_address(deps().settings, actor.person.platform),
        )

    @router.post(base, status_code=201)
    async def add(body: NewBody, caller: User) -> Connection:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        done = await settle(
            actor, "add", await connect.add_alone(deps(), actor, url=body.url, name=body.name)
        )
        assert isinstance(done, Done) and done.connection is not None, "an add makes a connection"
        return await connection_doc(actor, done.connection.id)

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

    @router.get(f"{base}/requests")
    async def open_requests(caller: Manager) -> list[Request]:  # pyright: ignore[reportUnusedFunction]
        tenant_id = caller.person.tenant_id
        asked = await inbox.open_requests(runtime.sessionmaker, tenant_id)
        known = await names(
            tenant_id,
            *(a.request.requested_by for a in asked),
            *(a.share.person_id for a in asked if a.share),
        )
        agents_by_share = {
            derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=a.id): a
            for a in await listed_agents(runtime, tenant_id)
        }
        out: list[Request] = []
        for entry in asked:
            row, conn, share = entry.request, entry.connection, entry.share
            person = known.people.get(share.person_id) if share and share.person_id else None
            agent = agents_by_share.get(share.agent_id) if share and share.agent_id else None
            out.append(
                Request(
                    id=str(row.id),
                    kind=row.kind,
                    connection=None
                    if conn is None
                    else Mentioned(id=str(conn.id), name=conn.name, host=shown_host(conn)),
                    agent=None
                    if conn is not None
                    else Ref(
                        id=agent.id if agent else str(share.agent_id if share else ""),
                        name=_agent_name(agent) if agent else entry.name,
                    ),
                    requested_by=known.person(row.requested_by),
                    created_at=row.created_at,
                    detail=inbox.detail(entry, who=person),
                    first_share=entry.first_share,
                    digests=[t.digest for t in entry.tools] + [s.digest for s in entry.skills],
                )
            )
        return out

    @router.post(f"{base}/requests/{{request_id}}/decision", status_code=204)
    async def decide(  # pyright: ignore[reportUnusedFunction]
        request_id: uuid.UUID,
        body: DecisionBody,
        caller: Manager,
    ) -> Response:
        actor = await asker(caller)
        await settle(
            actor,
            "decide",
            await requests.decide(
                deps().changes,
                actor,
                request_id,
                approve=body.approve,
                skills=body.skills,
                levels=body.levels,
                seen=set(body.seen),
            ),
        )
        return Response(status_code=204)

    @router.get(f"{base}/calls")
    async def recent_calls(  # pyright: ignore[reportUnusedFunction]
        caller: Manager,
        connection: uuid.UUID | None = None,
        person: uuid.UUID | None = None,
    ) -> list[Call]:
        tenant_id = caller.person.tenant_id
        conn = None
        if connection is not None:
            async with runtime.sessionmaker() as db:
                conn = await store.get_connection(db, tenant_id=tenant_id, connection_id=connection)
            if conn is None:
                return []
        found = await calls.recent(
            runtime.sessionmaker,
            tenant_id,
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
        )

    @router.get(f"{base}/{{connection_id}}")
    async def one(connection_id: uuid.UUID, caller: User) -> Connection:  # pyright: ignore[reportUnusedFunction]
        return await connection_doc(await asker(caller), connection_id)

    @router.patch(f"{base}/{{connection_id}}")
    async def change(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: PatchBody, caller: User
    ) -> Connection:
        actor = await asker(caller)
        if body.skills is not None:
            await settle(
                actor,
                "skills",
                await requests.set_skills_mode(deps().changes, actor, connection_id, body.skills),
            )
        return await connection_doc(actor, connection_id)

    @router.delete(f"{base}/{{connection_id}}", status_code=204)
    async def remove(connection_id: uuid.UUID, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        await settle(actor, "remove", await requests.remove(deps().changes, actor, connection_id))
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
        await settle(actor, "pause", await requests.pause(deps().changes, actor, connection_id))
        return await connection_doc(actor, connection_id)

    @router.post(f"{base}/{{connection_id}}/resume")
    async def resume(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, caller: User
    ) -> Connection:
        actor = await asker(caller)
        await settle(actor, "resume", await requests.resume(deps().changes, actor, connection_id))
        return await connection_doc(actor, connection_id)

    @router.post(f"{base}/{{connection_id}}/shares")
    async def share(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: ShareBody, caller: User, response: Response
    ) -> Share:
        actor = await asker(caller)
        done = await settle(
            actor,
            "share",
            await requests.share(
                deps().changes,
                actor,
                connection_id,
                audience=body.audience,
                person_id=body.person_id,
                space_id=body.space_id,
                seen=set(body.seen),
            ),
        )
        return await _shared(actor, done, response)

    @router.delete(f"{base}/{{connection_id}}/shares/{{share_id}}", status_code=204)
    async def unshare(connection_id: uuid.UUID, share_id: uuid.UUID, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        await settle(actor, "unshare", await requests.unshare(deps().changes, actor, share_id))
        return Response(status_code=204)

    @router.post(f"{base}/{{connection_id}}/sign-in")
    async def start_sign_in(connection_id: uuid.UUID, caller: User) -> Link:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        link = await calls.start_sign_in(deps(), actor, connection_id)
        await settle(
            actor, "sign_in", Refused(link.text) if isinstance(link, Unreached) else Done()
        )
        assert isinstance(link, str), "a refusal was raised"
        return Link(link=link)

    @router.delete(f"{base}/{{connection_id}}/sign-in", status_code=204)
    async def end_sign_in(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, caller: Annotated[WebCaller, Depends(current_caller)]
    ) -> Response:
        """Only the caller's own sign-in ends, so this works with Connections off too: the
        profile lists it either way."""
        actor = await asker(caller)
        await calls.end_sign_in(runtime.sessionmaker, actor.person, connection_id)
        await settle(actor, "sign_out", Done())
        return Response(status_code=204)

    async def levels_set(
        actor: Actor, connection_id: uuid.UUID, levels: Mapping[str, Level], seen: Sequence[str]
    ) -> list[Tool]:
        """Set these tools' levels in one review, and answer each as it stands."""
        await settle(
            actor,
            "tool",
            await requests.review(
                deps().changes, actor, connection_id, tools=levels, seen=set(seen)
            ),
        )
        async with runtime.sessionmaker() as db:
            conn = await store.get_connection(
                db, tenant_id=actor.person.tenant_id, connection_id=connection_id
            )
            rows = await store.list_tools(
                db, tenant_id=actor.person.tenant_id, connection_id=connection_id
            )
        if conn is None:
            raise HTTPException(status_code=404, detail=GONE)
        found = limits(deps().upstream.identity, conn)
        order = list(levels)
        return sorted(
            (_tool(row, rows, found) for row in rows if row.name in levels),
            key=lambda tool: order.index(tool.name),
        )

    @router.put(f"{base}/{{connection_id}}/tools")
    async def review_tools(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: ToolsBody, caller: Manager
    ) -> list[Tool]:
        return await levels_set(await asker(caller), connection_id, body.levels, body.seen)

    @router.put(f"{base}/{{connection_id}}/tools/{{name:path}}")
    async def review_tool(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID,
        name: str,
        body: ToolBody,
        caller: Manager,
    ) -> Tool:
        done = await levels_set(await asker(caller), connection_id, {name: body.level}, body.seen)
        if not done:
            raise HTTPException(status_code=404, detail=GONE)
        return done[0]

    @router.put(f"{base}/{{connection_id}}/outside")
    async def set_outside(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID, body: OutsideBody, caller: Manager
    ) -> Connection:
        actor = await asker(caller)
        await settle(
            actor,
            "outside",
            await requests.set_outside(deps().changes, actor, connection_id, outside=body.outside),
        )
        return await connection_doc(actor, connection_id)

    @router.put(f"{base}/{{connection_id}}/skills/{{uri:path}}")
    async def approve_skill(  # pyright: ignore[reportUnusedFunction]
        connection_id: uuid.UUID,
        uri: str,
        body: SkillBody,
        caller: Manager,
    ) -> Skill:
        actor = await asker(caller)
        await settle(
            actor,
            "skill",
            await requests.review(
                deps().changes, actor, connection_id, skills=(uri,), seen={body.digest}
            ),
        )
        async with runtime.sessionmaker() as db:
            rows = await store.list_skills(
                db, tenant_id=actor.person.tenant_id, connection_id=connection_id
            )
        row = next((s for s in rows if s.uri == uri), None)
        if row is None:
            raise HTTPException(status_code=404, detail=GONE)
        return Skill(uri=row.uri, name=row.name, digest=row.digest, state=row.state)

    @router.get("/api/agents/{agent_id}/shares")
    async def agent_shares(agent_id: str, caller: User) -> AgentShares:  # pyright: ignore[reportUnusedFunction]
        agent = await editable(caller, agent_id)
        tenant_id = caller.person.tenant_id
        found = await views.agent_shares(runtime.sessionmaker, tenant_id, agent)
        known = await names(tenant_id)
        return AgentShares(shares=[known.share(s) for s in found.shares], refusal=found.refusal)

    @router.post("/api/agents/{agent_id}/shares")
    async def share_agent(  # pyright: ignore[reportUnusedFunction]
        agent_id: str, body: ShareBody, caller: User, response: Response
    ) -> Share:
        actor = await asker(caller)
        agent = await editable(caller, agent_id)
        done = await settle(
            actor,
            "share_agent",
            await requests.share_agent(
                deps().changes,
                actor,
                agent,
                audience=body.audience,
                person_id=body.person_id,
                space_id=body.space_id,
            ),
        )
        return await _shared(actor, done, response)

    @router.delete("/api/agents/{agent_id}/shares/{share_id}", status_code=204)
    async def unshare_agent(agent_id: str, share_id: uuid.UUID, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        actor = await asker(caller)
        agent = await editable(caller, agent_id)
        await settle(
            actor,
            "unshare_agent",
            await requests.unshare_agent(deps().changes, actor, agent, share_id),
        )
        return Response(status_code=204)

    return router
