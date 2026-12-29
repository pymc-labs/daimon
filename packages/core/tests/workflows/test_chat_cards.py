"""Workflow cards in chat: the draft card's Publish, a confirmed run and the card that follows it."""

from __future__ import annotations

import asyncio
import inspect
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from daimon.core._models import Account, PlatformPrincipal, PlatformUserName, WorkflowVersion
from daimon.core.config import WebSettings
from daimon.core.connections import chat_cards as connection_cards
from daimon.core.connections import deps as connection_deps
from daimon.core.connections.model import Actor, Person, Refused
from daimon.core.defaults.metadata import tenant_scoped_display_title
from daimon.core.posted_controls import PostedCard, card_text
from daimon.core.stores import message_choices, workflow_runs, workflows
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import AccountRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.web_people import update_person
from daimon.core.stores.web_roles import set_workspace_role
from daimon.core.web_links import WebAt, WebLinks
from daimon.core.workflows import chat_cards, convert, gate, publish_asks, service, views
from daimon.core.workflows.access import Who
from daimon.core.workflows.catalog import tenant_agents, tenant_skills
from daimon.core.workflows.chat_cards import ChatPlace, Presser
from daimon.core.workflows.service import Env
from daimon.core.workflows.views import CLI_OPERATOR, Grant
from daimon.testing.builders import skill_listed
from daimon.testing.factories import make_web_person
from daimon.testing.workflows import NOW, World, ma_agents_with, make_settings, make_world
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NODES: dict[str, Any] = {
    "think": {
        "kind": "agent",
        "agent": "default",
        "title": "Read the deals",
        "instructions": "x",
        "next": "done",
    },
    "done": {"kind": "finish"},
}
PLACE = ChatPlace("discord", "100", "200", "300")


async def NO_LINKS(*_: object) -> None:  # web_awareness Off everywhere
    return None


async def _world(db_session: AsyncSession) -> tuple[World, Presser]:
    world = await make_world(db_session, NODES, "think")
    db_session.add(
        PlatformPrincipal(
            tenant_id=world.tenant_id, platform="discord", external_id="u1", account_id=world.owner
        )
    )
    await db_session.commit()
    return world, Presser(world.tenant_id, "discord", "u1")


def _ids(card: PostedCard) -> list[str]:
    return [b.custom_id or b.label for b in card.buttons]


async def test_the_draft_card_shows_what_publishing_approves(db_session: AsyncSession) -> None:
    world, _ = await _world(db_session)
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    draft = await service.get_draft(env, world.workflow_id)
    limits = "mail/send_reply: to is an address at example.com. Any text in body."
    grants = [Grant(kind="scoped_write", node="think", detail=d) for d in (limits, "x" * 400)]
    card = chat_cards.draft_card(
        world.workflow_id, draft.model_copy(update={"new_grants": grants}), None
    )
    assert f"Writes only within: {limits}" in card.facts
    assert any(f.startswith("Writes only within: xx") and f.endswith("…") for f in card.facts)
    assert "Publishing approves: writes only to set places." in card.facts
    waivers = [
        Grant(kind="untrusted_waiver", detail="Reviewed weekly."),
        Grant(kind="untrusted_waiver", node="think", detail="Reviewed."),
    ]
    card = chat_cards.draft_card(
        world.workflow_id, draft.model_copy(update={"new_grants": waivers}), None
    )
    assert (
        "Publishing approves: every step trusting outside input, a step that trusts outside input."
    ) in card.facts, "the workflow's waiver reads apart from a step's"
    assert "Trusts outside input because: Reviewed weekly." in card.facts, "the reason in view"
    assert "Fix before publishing: " in card.facts[-1], "the problem itself, not a count"


@pytest.mark.parametrize(
    ("trigger", "words"),
    [
        ({"at": "2030-01-05T09:00:00+00:00", "timezone": "Mars/Base"}, "Mars/Base"),
        ({"at": "next friday", "timezone": "UTC"}, "next friday"),
    ],
)
async def test_the_draft_card_holds_a_one_time_start_that_does_not_parse(
    db_session: AsyncSession, trigger: dict[str, str], words: str
) -> None:
    world, _ = await _world(db_session)
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    draft = await service.get_draft(env, world.workflow_id)
    spec = draft.spec | {"triggers": [{"kind": "schedule", **trigger}]}
    card = chat_cards.draft_card(world.workflow_id, draft.model_copy(update={"spec": spec}), None)
    assert words in card.facts[0], card.facts
    assert "Fix before publishing: " in card.facts[-1], "the problem still shows"


async def test_the_draft_card_publishes_its_own_revision_only(db_session: AsyncSession) -> None:
    world, presser = await _world(db_session)
    listed = MARouter()  # a card press lists the workspace's agents and skills itself
    listed.add_agent_list(*ma_agents_with({"default": []}, world.tenant_id))
    title = tenant_scoped_display_title(tenant_id=world.tenant_id, name="deck")
    skill = skill_listed(id="skill_deck", display_title=title).model_dump(mode="json")
    listed.add("GET", r"/v1/skills", lambda _r, _m: list_response([skill]))
    client = build_fake_anthropic(listed.dispatch)
    who = Who(world.tenant_id, world.owner)
    agents, skills = tenant_agents(client, world.tenant_id), tenant_skills(client, world.tenant_id)
    owner = Env(world.sm, world.settings, who, NOW, agents, skills)
    draft = await service.get_draft(owner, world.workflow_id)
    think = draft.spec["nodes"]["think"] | {"skills": ["deck"]}
    spec = draft.spec | {"name": "Deals", "nodes": draft.spec["nodes"] | {"think": think}}
    saved = await service.save_draft(
        owner, world.workflow_id, base_revision=draft.revision, spec=spec
    )
    card = chat_cards.draft_card(world.workflow_id, saved, None)
    assert card.headline == "📝 Deals"
    assert card.facts == ("Starts by hand", "1. Read the deals", "2. Done"), card.facts
    old = chat_cards._id(world.workflow_id, "publish", f"{draft.revision:x}")  # pyright: ignore[reportPrivateUsage]
    stale = await chat_cards.press(
        world.sm, world.settings, presser=presser, custom_id=old, place=PLACE, links=NO_LINKS
    )
    assert stale.say == chat_cards.STALE, "an older card cannot publish a newer draft"
    publish = _ids(card)[-1]
    done = await chat_cards.press(
        world.sm,
        world.settings,
        presser=presser,
        custom_id=publish,
        place=PLACE,
        links=NO_LINKS,
        client=client,
    )
    assert done.card is not None and done.card.headline == "✅ Deals: version 2 is live"
    async with world.sm() as session:
        live = await workflows.get_version(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=2
        )
    assert live is not None and live.skills == {"deck": {"id": "skill_deck", "version": "1"}}
    stranger = Presser(world.tenant_id, "discord", "u2")
    refused = await chat_cards.press(
        world.sm, world.settings, presser=stranger, custom_id=publish, place=PLACE, links=NO_LINKS
    )
    assert refused.say and refused.card is None, "a stranger's press is the service's refusal"


async def test_a_publish_pressed_twice_at_once_publishes_once(
    db_session: AsyncSession,
    apart_sm: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two service processes take the same Publish press: the row lock and `_is_live` make
    the second a repeat, so one version goes live and both cards say so."""
    world, presser = await _world(db_session)
    listed = MARouter()
    listed.add_agent_list(*ma_agents_with({"default": []}, world.tenant_id))
    client = build_fake_anthropic(listed.dispatch)
    owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    draft = await service.get_draft(owner, world.workflow_id)
    publish = chat_cards._id(world.workflow_id, "publish", f"{draft.revision:x}")  # pyright: ignore[reportPrivateUsage]
    both_checked, probed = asyncio.Barrier(2), service._probed  # pyright: ignore[reportPrivateUsage]

    async def checked_together(*args: Any, **kwargs: Any) -> Any:
        found = await probed(*args, **kwargs)
        await both_checked.wait()  # both pass the unlocked checks before either publishes
        return found

    monkeypatch.setattr(service, "_probed", checked_together)
    pressed = await asyncio.gather(
        *(
            chat_cards.press(
                apart_sm,
                world.settings,
                presser=presser,
                custom_id=publish,
                place=PLACE,
                links=NO_LINKS,
                client=client,
            )
            for _ in range(2)
        )
    )
    shown = {p.card.headline if p.card else p.say for p in pressed}
    assert shown == {"✅ T: version 2 is live"}, pressed
    async with world.sm() as session:
        versions = await session.scalars(
            select(WorkflowVersion.number).where(WorkflowVersion.workflow_id == world.workflow_id)
        )
        assert sorted(versions) == [1, 2], "the second press published nothing"


async def test_a_confirmed_run_starts_on_its_card_and_the_card_follows_it(
    db_session: AsyncSession,
) -> None:
    world, presser = await _world(db_session)
    now = datetime.now(UTC)  # presses run on the real clock
    card = chat_cards.confirm_card(world.workflow_id, "T", 1, {}, None)
    go = _ids(card)[0]
    pressed = await chat_cards.press(
        world.sm,
        world.settings,
        presser=presser,
        custom_id=go,
        place=PLACE,
        links=NO_LINKS,
        card_text=card_text(card),
    )
    assert pressed.card is not None and pressed.card.headline == "🔄 T: Run 1 running", pressed
    cancel = _ids(pressed.card)[-1]
    async with world.sm() as session:
        (run,) = await workflow_runs.carded_runs(
            session, platform="discord", ended_after=now, started_after=NOW - timedelta(days=1)
        )
    assert run.triggered_by["card"] == PLACE.ref(), "the run names the card it shows on"
    assert run.origin == PLACE.ref(), "a run started on a card posts back to it as `origin`"
    edits: list[tuple[ChatPlace, str]] = []

    async def edit(_: uuid.UUID, place: ChatPlace, shown: PostedCard) -> None:
        edits.append((place, shown.headline))

    seen: dict[uuid.UUID, tuple[str, datetime]] = {}

    async def follow(at: datetime) -> int:
        return await chat_cards.follow_cards(
            world.sm, platform="discord", edit=edit, links=NO_LINKS, seen=seen, now=at
        )

    assert await follow(now) == 1
    stopped = await chat_cards.press(
        world.sm, world.settings, presser=presser, custom_id=cancel, place=PLACE, links=NO_LINKS
    )
    assert stopped.card is not None and "stopped" in stopped.card.headline
    soon = now + timedelta(seconds=1)
    assert await follow(soon) == 0
    later = now + chat_cards.EDIT_EVERY
    assert await follow(later) == 1
    assert edits[-1] == (PLACE, "⏹️ T: Run 1 stopped"), edits


async def test_a_confirmation_card_starts_only_the_inputs_it_shows(
    db_session: AsyncSession,
) -> None:
    world, presser = await _world(db_session)
    card = chat_cards.confirm_card(world.workflow_id, "T", 1, {"x": "1"}, None)
    tampered = card_text(card).replace("x: ", "y: ")
    pressed = await chat_cards.press(
        world.sm,
        world.settings,
        presser=presser,
        custom_id=_ids(card)[0],
        place=PLACE,
        links=NO_LINKS,
        card_text=tampered,
    )
    assert pressed.say == chat_cards.CHANGED, "inputs that read back otherwise start nothing"


def test_inputs_read_back_from_the_card_as_shown() -> None:
    inputs = {"email": "jane@example.com", "n": 3, "flag": True, "s": "42", "note": "a\nb"}
    card = chat_cards.confirm_card(uuid.uuid4(), "T", 1, inputs, None)
    drawn = "\n\n".join(f"-# {fact}" for fact in card.facts).replace("&", "&amp;")
    assert chat_cards.confirmed_inputs(drawn, frozenset(inputs)) == inputs


def test_a_run_form_types_what_was_typed() -> None:
    spec = {
        "name": "Lead",
        "inputs": {
            "type": "object",
            "required": ["email"],
            "properties": {"email": {"type": "string"}, "n": {"type": "integer"}},
        },
    }
    form = chat_cards.run_form(uuid.uuid4(), spec, limit=5)
    assert form is not None and [f.key for f in form.fields] == ["email", "n"]
    assert chat_cards.form_inputs(form, {"n": "2"}) == "Fill in email."
    assert chat_cards.form_inputs(form, {"email": "a@b.c", "n": "2"}) == {"email": "a@b.c", "n": 2}
    assert chat_cards.run_form(uuid.uuid4(), spec, limit=1) is None, "too many fields: the web"


async def test_every_chat_entry_refuses_while_workflows_are_off(db_session: AsyncSession) -> None:
    world, presser = await _world(db_session)
    off = world.settings.model_copy(update={"features": {"workflows": "off"}})
    entries = {
        name
        for name, fn in inspect.getmembers(chat_cards, inspect.iscoroutinefunction)
        if "presser" in inspect.signature(fn).parameters and name != "env_of"
    }
    assert entries == {
        "press",
        "submit_form",
        "open_pressed",
        "list_for",
        "pick",
        "move_routine",
    }, entries
    wid = world.workflow_id

    async def never(*_: object) -> Any:
        raise AssertionError("nothing is posted while workflows are off")

    run = chat_cards._id(wid, "run")  # pyright: ignore[reportPrivateUsage]
    pressed = await chat_cards.press(
        world.sm, off, presser=presser, custom_id=run, place=PLACE, links=NO_LINKS
    )
    form = f"wff:{wid}:l"
    said = [
        pressed.say,
        await chat_cards.submit_form(world.sm, off, presser=presser, form_id=form, raw={}),
        await chat_cards.open_pressed(
            world.sm, off, presser, wid, test=False, links=NO_LINKS, post=never, edit=never
        ),
        await chat_cards.list_for(world.sm, off, presser),
        card_text(await chat_cards.pick(world.sm, off, presser, str(wid), NO_LINKS)),
    ]
    assert all(gate.OFF in str(s) for s in said), said
    moved = await chat_cards.move_routine(world.sm, off, presser, uuid.uuid4())
    assert moved is not None and convert.ADMINS in moved, "a person who is not an admin is refused"


async def test_a_card_links_the_web_only_where_web_awareness_is_on_at_its_place(
    db_session: AsyncSession,
) -> None:
    world, presser = await _world(db_session)
    presser = Presser(world.tenant_id, "discord", "u1", channel_id="100", thread_id="300")
    asked: list[tuple[str | None, str | None]] = []
    on = WebLinks.from_settings(WebSettings(public_url="https://app.example.com"))  # type: ignore[call-arg]
    assert on is not None

    def at(links: bool) -> WebAt:
        async def gate(tenant: uuid.UUID, channel: str | None, thread: str | None) -> Any:
            asked.append((channel, thread))
            return on.for_tenant(tenant, admin=False) if links else None

        return gate

    pause = chat_cards._id(world.workflow_id, "pause")  # pyright: ignore[reportPrivateUsage]
    for links, shown in ((True, True), (False, False)):
        pressed = await chat_cards.press(
            world.sm, world.settings, presser=presser, custom_id=pause, place=PLACE, links=at(links)
        )
        assert pressed.card is not None, pressed
        assert ("Open in web" in _ids(pressed.card)) is shown, (links, _ids(pressed.card))
    assert asked == [("100", "300")] * 2, "the press asks at the channel and thread it came from"
    picked = await chat_cards.pick(
        world.sm, world.settings, presser, str(world.workflow_id), at(False)
    )
    assert "Open in web" not in _ids(picked), "the panel's card follows the same gate"


async def test_running_a_paused_workflow_from_its_card_says_to_resume_it(
    db_session: AsyncSession,
) -> None:
    world, presser = await _world(db_session)
    async with world.sm.begin() as session:
        await workflows.set_status(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, status="paused"
        )
    go = _ids(chat_cards.confirm_card(world.workflow_id, "T", 1, {}, None))[0]
    pressed = await chat_cards.press(
        world.sm, world.settings, presser=presser, custom_id=go, place=PLACE, links=NO_LINKS
    )
    assert pressed.card is not None, pressed
    assert pressed.card.headline == "🛡️ This workflow is paused. Resume it to run it."


class _Asking:
    """A workflow's owner (u1) whose agent asks to publish, an admin (a1), and the chat the
    cards go through."""

    def __init__(self, world: World, admin: uuid.UUID) -> None:
        self.world, self.admin = world, admin
        self.sent: list[tuple[str, PostedCard]] = []
        self.edited: list[tuple[ChatPlace, PostedCard]] = []
        self.links: WebAt = NO_LINKS

    async def press(
        self, user: str, custom_id: str, place: ChatPlace, comment: str | None = None, **kw: Any
    ) -> Any:
        return await chat_cards.press(
            self.world.sm,
            self.world.settings,
            presser=Presser(self.world.tenant_id, "discord", user, **kw),
            custom_id=custom_id,
            place=place,
            links=NO_LINKS,
            comment=comment,
        )

    async def ask(self) -> publish_asks.Asked:
        who = Who(self.world.tenant_id, self.world.owner, external=True)
        env = Env(self.world.sm, self.world.settings, who, NOW)
        asked = await publish_asks.publish_or_ask(env, self.world.workflow_id, "", source="chat")
        assert isinstance(asked, publish_asks.Asked), "an agent never publishes"
        return asked

    def to(self, user: str) -> tuple[ChatPlace, PostedCard]:
        """The last card `user` got, and where."""
        n = max(n for n, (u, _) in enumerate(self.sent, 1) if u == user)
        return ChatPlace("discord", "dm", f"m{n}"), self.sent[n - 1][1]

    async def follow(self) -> int:
        async def send(_: uuid.UUID, user: str, card: PostedCard) -> ChatPlace:
            self.sent.append((user, card))
            return ChatPlace("discord", "dm", f"m{len(self.sent)}")

        async def edit(_: uuid.UUID, place: ChatPlace, card: PostedCard) -> None:
            self.edited.append((place, card))

        return await chat_cards.follow_requests(
            self.world.sm,
            self.world.settings,
            platform="discord",
            send=send,
            edit=edit,
            links=self.links,
            now=NOW,
        )


async def _link(db_session: AsyncSession, world: World, user: str, account: uuid.UUID) -> None:
    for row in (
        PlatformPrincipal(
            tenant_id=world.tenant_id, platform="discord", external_id=user, account_id=account
        ),
        PlatformUserName(
            tenant_id=world.tenant_id, platform="discord", platform_user_id=user, display_name=user
        ),
    ):
        db_session.add(row)


async def _shared_with(db_session: AsyncSession, world: World, role: Any) -> uuid.UUID:
    """A new account with `role` on the shared workflow."""
    account = Account(tenant_id=world.tenant_id)
    db_session.add(account)
    await db_session.flush()
    await workflows.update_settings(
        db_session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, visibility="shared"
    )
    await workflows.set_access(
        db_session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, role=role,
        granted_by=world.owner, account_id=account.id,
    )  # fmt: skip
    await db_session.commit()
    return account.id


async def _pick(
    db_session: AsyncSession, world: World, account: uuid.UUID, *, off: bool = False
) -> None:
    """An admin picked `account` for publish requests, and they turned them off if `off`."""
    await message_choices.change(
        db_session,
        tenant_id=world.tenant_id,
        account_id=account,
        kind="publish",
        picked=True,
        off=off or None,
    )
    await db_session.commit()


async def _asking(db_session: AsyncSession, *, picked: bool = True) -> _Asking:
    """`_Asking`, its admin picked for publish requests unless `picked` is False."""
    hook = {"triggers": [{"id": "hook", "kind": "webhook"}]}
    world = await make_world(db_session, {"f": {"kind": "finish"}}, "f", spec_fields=hook)
    admin = Account(tenant_id=world.tenant_id, role="admin")
    db_session.add(admin)
    await db_session.flush()
    await _link(db_session, world, "u1", world.owner)
    await _link(db_session, world, "a1", admin.id)
    await set_dm_enabled(db_session, tenant_id=world.tenant_id, enabled=True)
    await db_session.commit()
    if picked:
        await _pick(db_session, world, admin.id)
    return _Asking(world, admin.id)


async def test_an_agents_publish_reaches_its_person_and_the_picked_admin(
    db_session: AsyncSession,
) -> None:
    chat = await _asking(db_session)
    asked = await chat.ask()
    assert asked == publish_asks.Asked("T: waiting for u1 or a1 to approve", views.TOLD_BY_DM)
    assert await chat.follow() == 2 and [u for u, _ in chat.sent] == ["u1", "a1"]
    tenant = chat.world.tenant_id
    for user, stop in (("u1", "routines"), ("a1", "publish")):
        _, card = chat.to(user)
        assert card.headline == "🔐 u1's agent asks to publish T"
        assert "Approving allows: an unsigned webhook." in card.facts, card.facts
        assert chat_cards.RUNS_AS_APPROVER in card.facts, card.facts
        assert [b.label for b in card.buttons] == ["Decline", "Approve", "Stop these"]
        assert card.buttons[-1].custom_id == f"cnr:{tenant}:stop-{stop}", card.buttons
    dm, card = chat.to("u1")
    done = await chat.press("u1", _ids(card)[-2], dm)
    assert done.card is not None and done.card.headline == "✅ T: version 2 is live", done
    assert await chat.follow() == 2 and {p for p, _ in chat.edited} == {dm, chat.to("a1")[0]}
    assert done.card.facts == ("Approved.",), "their own answer does not name them"
    assert {p: c.facts for p, c in chat.edited} == {
        dm: ("Approved.",),
        chat.to("a1")[0]: ("Approved by u1.",),
    }, "everyone else reads who"
    assert len(chat.sent) == 2, "they decided it themself: no answer to send them"
    assert await chat.follow() == 0, "each card hears once"


async def test_the_answer_to_an_agents_publish_reaches_its_person_with_the_comment(
    db_session: AsyncSession,
) -> None:
    """Decline opens its optional comment box; the person whose agent asked gets the answer,
    and what to do next, by private message, once."""
    chat = await _asking(db_session)
    world = chat.world
    await chat.ask()
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    pending = (await service.get(env, world.workflow_id)).pending_request
    assert pending is not None and pending.told == views.TOLD_BY_DM, pending
    await chat.follow()
    (dm, asked), (theirs, _) = chat.to("a1"), chat.to("u1")
    decline = _ids(asked)[0]
    opened = await chat.press("a1", decline, dm)
    assert opened.form is not None and opened.form.submit_id == decline, opened
    assert [f.label for f in opened.form.fields] == ["What to change"], opened.form
    assert not opened.form.fields[0].required, "the comment is optional"
    comment = "Sign the webhook first."
    await chat.press("a1", decline, dm, comment=comment)
    assert await chat.follow() == 3, "both cards edited, the answer sent"
    assert {p: c.facts for p, c in chat.edited} == {
        dm: ("Declined.", f"“{comment}”"),
        theirs: ("Declined by a1.", f"“{comment}”"),
    }
    _, card = chat.to("u1")
    assert card.headline == "🚫 T: not published", chat.sent
    assert card.facts == (
        "Declined by a1.",
        f"“{comment}”",
        "Ask a1 what to change, then publish again.",
    )
    assert await chat.follow() == 0, "told once"
    assert card.buttons[-1].custom_id == f"cnr:{world.tenant_id}:stop-routines", card.buttons
    decided = (await service.get(env, world.workflow_id)).decided_request
    assert decided is not None and decided.status == "rejected", decided
    assert (decided.decided_by and decided.decided_by.name, decided.comment) == ("a1", comment)
    async with world.sm.begin() as session:
        await set_dm_enabled(session, tenant_id=world.tenant_id, enabled=False)
    async with world.sm() as session:
        request = await publish_requests.latest_request(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert request is not None
        told = await views.told_where(session, {}, request)
    assert told == views.TOLD_LATER, "no DM reaches them: the workflow shows it"
    by_cli = chat_cards.outcome_card(request, CLI_OPERATOR, None, requester=True)
    assert by_cli.facts[-1] == "Ask an admin what to change, then publish again.", by_cli


async def test_a_person_who_turned_their_messages_off_gets_no_card_and_no_answer(
    db_session: AsyncSession,
) -> None:
    chat = await _asking(db_session)
    world = chat.world
    await message_choices.change(
        db_session, tenant_id=world.tenant_id, account_id=world.owner, kind="routines", off=True
    )
    await db_session.commit()
    asked = await chat.ask()
    assert asked == publish_asks.Asked("T: waiting for a1 to approve", views.TOLD_LATER), asked
    await chat.follow()
    dm, card = chat.to("a1")
    await chat.press("a1", _ids(card)[0], dm, comment="No")
    assert await chat.follow() == 1, "only the admin's card is edited"
    assert [u for u, _ in chat.sent] == ["a1"], "the person got no private message"


async def test_an_admin_gets_publish_requests_only_once_picked_and_until_they_stop_them(
    db_session: AsyncSession,
) -> None:
    chat = await _asking(db_session, picked=False)
    world = chat.world
    await message_choices.change(
        db_session, tenant_id=world.tenant_id, account_id=world.owner, kind="routines", off=True
    )
    await db_session.commit()
    nobody = "T: waiting for its owner or an admin to approve it in the web app's inbox"
    assert (await chat.ask()).waiting == nobody
    assert await chat.follow() == 0 and not chat.sent, "nobody is messaged"
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    pending = (await service.get(env, world.workflow_id)).pending_request
    assert pending is not None, "the request waits in the inbox"
    await _pick(db_session, world, chat.admin)
    assert await chat.follow() == 0 and not chat.sent, "a pick sends nothing older"
    await chat.ask()
    assert await chat.follow() == 1 and [u for u, _ in chat.sent] == ["a1"]
    stop = chat.sent[0][1].buttons[-1].custom_id or ""
    assert connection_cards.parse_custom_id(stop) == (world.tenant_id, "stop-publish")
    deps = connection_deps.build(
        sessions=world.sm, client=build_fake_anthropic(MARouter().dispatch), fernet=None,
        settings=make_settings(), clock=lambda: NOW,
    )  # fmt: skip
    admin = Actor(Person(world.tenant_id, chat.admin, "discord", "a1", None), admin=True)
    pressed = await connection_cards.press(deps, None, admin, stop)
    assert isinstance(pressed, Refused) and pressed.notice, pressed
    assert pressed.text.startswith("You won't get these any more"), pressed.text
    async with world.sm() as session:
        assert await message_choices.is_off(session, account_id=chat.admin, kind="publish")
    assert (await chat.ask()).waiting == nobody
    await chat.follow()
    assert len(chat.sent) == 1, "the next request is not sent to them"


async def test_a_replaced_request_says_so_on_its_cards_and_takes_no_press(
    db_session: AsyncSession,
) -> None:
    chat = await _asking(db_session)
    await chat.ask()
    await chat.follow()
    dm, card = chat.to("a1")
    await chat.ask()
    assert await chat.follow() == 4, "the old cards edited, the new request's cards sent"
    replaced = "🔁 T: a newer request replaced this one"
    assert [c.headline for _, c in chat.edited] == [replaced, replaced], chat.edited
    assert [u for u, _ in chat.sent] == ["u1", "a1"] * 2, "nobody is told it was declined"
    old = await chat.press("a1", _ids(card)[-2], dm)
    assert old.say == "A newer request replaced this one.", old


async def test_decline_opens_its_box_for_a_pending_request_only_and_checks_who_on_submit(
    db_session: AsyncSession,
) -> None:
    chat = await _asking(db_session)
    await _link(db_session, chat.world, "e1", await _shared_with(db_session, chat.world, "editor"))
    await db_session.commit()
    await chat.ask()
    await chat.follow()
    dm, card = chat.to("a1")
    decline = _ids(card)[0]
    editor = await chat.press("e1", decline, dm)
    assert editor.form is not None, "the box opens for anyone: standing is read on submit"
    refused = await chat.press("e1", decline, dm, comment="")
    assert refused.say == "Only the workflow's owner or an admin can decide this. Ask u1.", refused
    await chat.press("a1", decline, dm, comment="No", admin=True)
    stale = await chat.press("a1", decline, dm)
    assert stale.form is None and stale.card is not None, stale
    assert stale.card.headline == "🚫 T: not published", stale.card.headline
    gone = f"wfc:{uuid.uuid4()}:decline"
    assert (await chat.press("a1", gone, dm)).say == "This request is gone."


async def test_an_approval_keeps_no_comment_text(db_session: AsyncSession) -> None:
    chat = await _asking(db_session)
    await chat.ask()
    await chat.follow()
    dm, card = chat.to("a1")
    await chat.press("a1", _ids(card)[-2], dm, comment="What to change", admin=True)
    async with chat.world.sm() as session:
        row = await publish_requests.latest_request(
            session, tenant_id=chat.world.tenant_id, workflow_id=chat.world.workflow_id
        )
    assert row is not None and row.status == "approved" and row.comment is None, row


async def test_a_failed_round_leaves_the_request_for_the_next(db_session: AsyncSession) -> None:
    chat = await _asking(db_session)
    await chat.ask()

    async def broken(*_: object) -> None:
        raise RuntimeError("links")

    chat.links = broken
    assert await chat.follow() == 0 and not chat.sent, "the round failed"
    chat.links = NO_LINKS
    assert await chat.follow() == 2, "the next round sends the cards"


async def test_admin_cards_go_to_who_is_one_and_a_press_reads_admin_standing_live(
    db_session: AsyncSession,
) -> None:
    """A suspended admin gets no card; a web-granted owner linked in chat does. A press
    stores the platform's live standing first, so a demoted admin's press is refused."""
    chat = await _asking(db_session)
    world = chat.world
    tenant = await get_tenant(db_session, world.tenant_id)
    assert tenant is not None
    suspended = Account(tenant_id=world.tenant_id, role="admin")
    owner = Account(tenant_id=world.tenant_id)
    db_session.add_all([suspended, owner])
    await db_session.flush()
    await _link(db_session, world, "s1", suspended.id)
    await _link(db_session, world, "o1", owner.id)
    person = await make_web_person(
        db_session, tenant=tenant, account=AccountRow.model_validate(suspended)
    )
    await update_person(db_session, person_id=person.id, status="suspended")
    await set_workspace_role(
        db_session,
        tenant_id=world.tenant_id,
        account_id=owner.id,
        role="owner",
        granted_by_account_id=None,
    )
    await _shared_with(db_session, world, "viewer")
    await db_session.commit()
    for account in (suspended.id, owner.id):
        await _pick(db_session, world, account)
    await chat.ask()
    await chat.follow()
    assert sorted(u for u, _ in chat.sent) == ["a1", "o1", "u1"], chat.sent
    dm, card = chat.to("a1")
    approve = _ids(card)[-2]
    refused = await chat.press("a1", approve, dm, admin=False)
    assert refused.say == "Only the workflow's owner or an admin can decide this. Ask u1.", refused
    done = await chat.press("a1", approve, dm, admin=True)
    assert done.card is not None and done.card.headline.startswith("✅"), done


@pytest.mark.parametrize("role", ["editor", "admin"])
async def test_an_approved_request_runs_as_who_approved_it_never_as_the_owner(
    db_session: AsyncSession, role: str
) -> None:
    """An editor's agent asks: the editor or an admin may approve, as themself. The owner's
    access is used only by what the owner publishes or approves."""
    world = (await _asking(db_session)).world
    await _shared_with(db_session, world, "viewer")
    editor = await _shared_with(db_session, world, "editor")
    await _link(db_session, world, "e1", editor)
    await db_session.commit()
    env = Env(world.sm, world.settings, Who(world.tenant_id, editor, external=True), NOW)
    draft = await service.get_draft(env, world.workflow_id)
    hook = {"triggers": [{"id": "other", "kind": "webhook"}]}
    await service.save_draft(
        env, world.workflow_id, base_revision=draft.revision, spec=draft.spec | hook
    )
    await service.request_publish(env, world.workflow_id, "")
    async with world.sm() as session:
        request = await publish_requests.pending_request(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert request is not None
    with pytest.raises(service.Forbidden, match="needs a person"):
        await service.decide_publish_request(env, request.id, approve=True, comment=None)
    decider = editor
    if role == "admin":
        admin = Account(tenant_id=world.tenant_id, role="admin")
        db_session.add(admin)
        await db_session.flush()
        await _link(db_session, world, "a2", admin.id)
        await db_session.commit()
        decider = admin.id
    who = Who(world.tenant_id, decider, admin=role == "admin")
    person = Env(world.sm, world.settings, who, NOW)
    done = await service.decide_publish_request(person, request.id, approve=True, comment=None)
    async with world.sm() as session:
        live = await workflows.get_version(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
            number=done.version or 0,
        )  # fmt: skip
        grants = await workflow_runs.live_grants(
            session, workflow_id=world.workflow_id, version=done.version or 0
        )
    assert live is not None and live.maker_account_id == decider
    assert (live.published_by_account_id, live.approved_by_account_id) == (editor, decider)
    assert {g.approved_by_account_id for g in grants} == {decider}, grants


def test_a_schedule_reads_in_words_where_its_time_zone_is_known() -> None:
    weekly = {"kind": "schedule", "cron": "0 9 * * 1", "timezone": "Europe/Berlin"}
    words = chat_cards._triggers({"triggers": [weekly]})  # pyright: ignore[reportPrivateUsage]
    assert words == "Starts every Monday at 09:00 Europe/Berlin"


def test_a_schedule_without_a_time_zone_reads_in_the_zone_the_scheduler_uses() -> None:
    weekly = {"kind": "schedule", "cron": "0 9 * * 1"}

    def says(spec: dict[str, Any]) -> str:
        return chat_cards._triggers({"triggers": [weekly], **spec})  # pyright: ignore[reportPrivateUsage]

    assert says({}) == "Starts every Monday at 09:00 UTC"
    assert says({"timezone": "Europe/Berlin"}) == "Starts every Monday at 09:00 Europe/Berlin"


def test_a_one_time_schedule_reads_in_words_in_the_zone_the_scheduler_uses() -> None:
    once = {"kind": "schedule", "at": "2027-01-05T09:00:00Z"}
    zone = {"timezone": "Europe/Berlin"}

    def says(spec: dict[str, Any]) -> str:
        return chat_cards._triggers({"triggers": [once], **spec})  # pyright: ignore[reportPrivateUsage]

    assert says({}) == "Starts once on Tuesday 5 January at 09:00 UTC"
    assert says(zone) == "Starts once on Tuesday 5 January at 10:00 Europe/Berlin"
