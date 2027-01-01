"""Artifact tools: publish from an upload, who may call what, and page-event watches."""

from __future__ import annotations

import asyncio
import html
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.middleware.held_tools import held_tool_refusal
from daimon.adapters.mcp.tools import _session_gate
from daimon.adapters.mcp.tools import artifacts as artifact_tools
from daimon.adapters.mcp.tools import watches as watch_tools
from daimon.adapters.mcp.tools.artifacts import (
    PersonCall,
    Written,
    delete_impl,
    hosted_page_publish_requires_approval,
    hub_call,
    list_impl,
    person_call,
    publish_impl,
    query_impl,
    source_impl,
    transfer_impl,
    upload_url_impl,
    write_impl,
)
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.artifact_pages.access import PageChange
from daimon.core.artifact_pages.documents import BatchWrite, CollectionRule, DocumentWrite
from daimon.core.artifact_pages.keys import page_event_key
from daimon.core.authz import AgentRef, Place, Subject
from daimon.core.config import ArtifactPagesSettings, Settings
from daimon.core.continuity.page_events import sign_page_event
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import ResolverCache
from daimon.core.membership import Membership
from daimon.core.session_seal import origin_stamp
from daimon.core.session_snapshot import hash_tools, session_tools, snapshot_from_created_session
from daimon.core.stores import artifact_pages as store
from daimon.core.stores import watches, web_identities, web_people, workflow_runs, workflows
from daimon.core.stores import web_roles as roles_store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.agent_tool_rules import set_rule
from daimon.core.stores.domain import (
    AccountRow,
    LockReader,
    LockWriter,
    PageLock,
    Role,
    TenantRow,
)
from daimon.core.stores.file_uploads import store_upload_content
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session, create_origin
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.tool_safety import ToolSafetyPolicy, page_publish_decision
from daimon.core.turn_hold import TurnHold
from daimon.core.web_identity import chat_identities, place_of
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.db import build_test_engine, isolated_test_schema
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.ma_models import ma_agent
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience, link_discord_member
from daimon.testing.watch_fixtures import install_poll_ports
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool

from .harness import auth_identity, discord_turn_origin

pytestmark = pytest.mark.fresh_schema

PUBLIC_URL = "https://daimon.example.com"
CRYPTO_KEY = Fernet.generate_key().decode()
LIMITS = ArtifactPagesSettings(workspaces="*")
HTML = "<!doctype html><html><head></head><body>Votes</body></html>"


@dataclass
class World:
    factory: async_sessionmaker[AsyncSession]
    runtime: SimpleNamespace
    tenant: TenantRow
    account: AccountRow
    person_id: uuid.UUID
    auth: AuthIdentity


@pytest.fixture
async def world(db_session_factory: async_sessionmaker[AsyncSession], monkeypatch) -> World:
    """A workspace member who is also a Discord user with a live thread, and a runtime
    with a page host and one crypto key."""
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    async with db_session_factory.begin() as db:
        await install_poll_ports(db)
        await watches.set_watch_control(db, scope="global", enabled=True)
        tenant = await make_tenant(db)
        account = await make_account(db, tenant=tenant)
        await make_platform_principal(
            db, platform="discord", external_id="123", tenant=tenant, account=account
        )
        person = await make_web_person(db, tenant=tenant, account=account, display_name="Ada")
        await create_thread_session(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="4242",
            channel_id="4241",
            account_id=account.id,
            ma_session_id="session-bound",
            ma_agent_id="agent-bound",
        )
    runtime = SimpleNamespace(
        session_factory=db_session_factory,
        client=object(),
        resolver_cache=ResolverCache(),
        membership_resolver=SimpleNamespace(
            resolve=AsyncMock(return_value=Membership(is_member=True))
        ),
        settings=Settings(
            _env_file=None,  # pyright: ignore[reportCallIssue]
            database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
            web={"public_url": PUBLIC_URL},  # pyright: ignore[reportArgumentType]
            crypto={"keys": [CRYPTO_KEY]},  # pyright: ignore[reportArgumentType]
            mcp={"public_url": "https://os.example/mcp"},  # pyright: ignore[reportArgumentType]
            artifact_pages=LIMITS,
            features={"artifacts": "on"},
        ),
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="123",
        external_id=tenant.external_id,
        chat_session_id="grant",
    )
    return World(db_session_factory, runtime, tenant, account, person.id, auth)


@asynccontextmanager
async def turn(
    world: World, *, human: bool = True, dm: bool = False, attended: bool = True
) -> AsyncIterator[str]:
    """A live Discord turn of the member, in the thread or their `dm`; `human` says whether
    their own message started it (a routine's turn is not) and `attended` whether anyone
    waits on it (a routine's or a timer's turn is not)."""
    async with discord_turn_origin(
        world.factory,
        world.tenant,
        world.account,
        parent_channel_id="dm:777" if dm else "4241",
        thread_id="dm:777" if dm else "4242",
        responder_ma_agent_id="agent-bound",
        chat_session_id="grant",
        platform_message_id="m-1",
    ) as origin:
        async with world.factory.begin() as db:
            await bind_origin_session(
                db,
                origin_id=origin.id,
                chat_session_id="grant",
                human_invocation=human,
                attended=attended,
            )
        yield str(origin.id)


async def put_page(world: World, slug: str = "votes", **change) -> None:
    """Publish `slug` for the member straight through the store."""
    async with world.factory.begin() as db:
        await store.publish(
            db,
            tenant_id=world.tenant.id,
            agent_id="agent-bound",
            account_id=world.account.id,
            is_admin=False,
            slug=slug,
            title="Votes",
            html=HTML,
            change=PageChange(**change),
            origin=None,
            new_link=False,
            now=datetime.now(UTC),
            limits=LIMITS,
        )


async def test_publish_from_an_upload_makes_a_version_at_the_page_address(world: World) -> None:
    """The upload handle's bytes become version 1, the result is the page address, and the
    version records the message whose turn published it."""
    slot = await upload_url_impl(world.runtime, world.auth, "votes.html")
    token = slot.upload_url.rsplit("/", 1)[1]
    async with world.factory.begin() as db:
        landed = await store_upload_content(
            db, upload_token=token, data=HTML.encode(), now=datetime.now(UTC)
        )
    assert landed is not None, "the PUT landed"

    async with turn(world) as origin_id:
        page = await publish_impl(
            world.runtime,
            world.auth,
            by=await person_call(world.runtime, world.auth, origin_id),
            slug="votes",
            upload=slot.upload,
            title="Votes",
            events=True,
        )

    assert page.version == 1 and page.events, page
    async with world.factory() as db:
        artifact = await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")
        assert artifact is not None
        version = await store.get_version(db, artifact.id, 1)
    assert page.url == f"{PUBLIC_URL}/a/{artifact.public_id}/votes"
    assert version is not None and version.html == HTML
    assert (version.origin_platform, version.origin_thread_id, version.origin_message_id) == (
        "discord",
        "4242",
        "m-1",
    )
    assert page.owner is not None and page.owner.id == world.person_id


async def test_a_room_tied_agent_cannot_open_a_page_without_a_card(world: World) -> None:
    await put_page(world, access="public")
    async with world.factory.begin() as db:
        await seed_access_policy(
            db,
            tenant_id=world.tenant.id,
            policy=TenantAccessPolicy(agent_channel_pins={"daimon": ("4241",)}),
            written_by=world.account.id,
        )
    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        with pytest.raises(ToolError, match="ask me to share it more widely"):
            await publish_impl(
                world.runtime,
                world.auth,
                by=by,
                slug="votes",
                title="Changed",
                new_link=True,
            )
        with pytest.raises(ToolError, match="Ask me to publish it for the team"):
            await publish_impl(
                world.runtime,
                world.auth,
                by=by,
                slug="votes",
                access_mode="people",
                people=["reader@example.com"],
            )
        page = await publish_impl(
            world.runtime,
            world.auth,
            by=by,
            slug="votes",
            access_mode="workspace",
            title="For the team",
        )
        assert page.title == "For the team"
        with pytest.raises(ToolError, match="Ask me to publish it for the team"):
            await publish_impl(
                world.runtime,
                world.auth,
                by=by,
                slug="votes",
                access_mode="public",
            )


async def test_page_rule_reads_stored_audience_and_all_agent_names(world: World) -> None:
    await put_page(world, access="public")
    async with world.factory.begin() as db:
        await seed_access_policy(
            db,
            tenant_id=world.tenant.id,
            policy=TenantAccessPolicy(agent_rules={"provider": AgentRule(runs_in=("4241",))}),
            written_by=world.account.id,
        )
        visitor_account = await make_account(db, tenant=world.tenant)
        visitor = await web_people.create_invited(
            db,
            person_id=uuid.uuid4(),
            tenant_id=world.tenant.id,
            account_id=visitor_account.id,
            kind="visitor",
            display_name="Guest reader",
            workspace_name="Test Workspace",
            email="reader@example.com",
            invite_id=None,
            invited_by_account_id=world.account.id,
        )
        mate = await make_account(db, tenant=world.tenant)
        await make_platform_principal(
            db, tenant=world.tenant, account=mate, platform="discord", external_id="mate"
        )
    await put_page(world, slug="team", people=(visitor_account.id,))
    await put_page(world, slug="closed", access="people", people=(mate.id, visitor_account.id))
    async with world.factory() as db:
        policy = await load_access_policy(db, tenant_id=world.tenant.id)

        async def decide(
            *,
            slug: str,
            agent: AgentRef,
            access: str | None = None,
            people: list[str] | None = None,
            editors: list[str] | None = None,
            asker: uuid.UUID | None = world.account.id,
            client: bool = False,
            hold: TurnHold | None = None,
        ):
            return await page_publish_decision(
                db,
                tenant_id=world.tenant.id,
                policy=policy,
                subject=Subject(client=client),
                agent=agent,
                origin=Place.from_origin(parent_channel_id="4241", thread_id="4242"),
                hold=hold,
                account_id=asker,
                chat_admin=False,
                own_dm=False,
                slug=slug,
                args={"access": access, "people": people, "editors": editors},
            )

        named = AgentRef.of("seeded", "provider")
        public = await decide(slug="votes", agent=named)
        assert public.needs_card and public.audience == "Anyone with the link"
        assert public.title == "Votes"
        assert not (await decide(slug="votes", agent=named, access="workspace")).needs_card
        assert not (await decide(slug="new-team-page", agent=named)).needs_card
        assert (await decide(slug="votes", agent=AgentRef.unresolved())).needs_card
        visitor_page = await page_publish_decision(
            db,
            tenant_id=world.tenant.id,
            policy=policy,
            subject=Subject(),
            agent=named,
            origin=Place.from_origin(parent_channel_id="4241", thread_id="4242"),
            hold=None,
            account_id=world.account.id,
            chat_admin=False,
            own_dm=False,
            slug="visitor-page",
            args={"title": "A visitor page", "access": "people", "people": [str(visitor.id)]},
        )
        assert visitor_page.needs_card
        assert visitor_page.audience == "Guest reader"
        # A team page a guest can already open, or one that names a guest editor.
        kept = await decide(slug="team", agent=named)
        assert kept.needs_card and kept.audience == "Everyone on the team, Guest reader"
        assert not (await decide(slug="team", agent=named, people=[])).needs_card
        editor = await decide(slug="new-page", agent=named, editors=[str(visitor.id)])
        assert editor.needs_card and editor.audience == "Everyone on the team, Guest reader"
        emails = [f"reader-{n}@example.com" for n in range(25)]
        many = await decide(slug="new-page", agent=named, access="people", people=emails)
        assert many.audience.endswith("reader-19@example.com and 5 more")
        long = await decide(
            slug="new-page", agent=named, access="people", people=["a@" + "b" * 3000]
        )
        assert len(long.audience) == 60
        # The asker's own page shows its readers; one closed to them keeps its title and names.
        own = await decide(slug="closed", agent=named)
        assert own.title == "Votes"
        assert own.audience.split(", ")[0] == "Guest reader" and ", " in own.audience, (
            "the guest who caused the card comes first"
        )
        # `mate` may read "closed", but the page tools refuse a reader; "votes" is public.
        for slug, change, audience in (
            ("closed", {}, "People already on the page"),
            ("closed", {"access": "workspace"}, "Everyone on the team, People already on the page"),
            ("votes", {}, "Anyone with the link"),
        ):
            shut = await decide(slug=slug, agent=named, asker=mate.id, **change)
            assert shut.needs_card and (shut.title, shut.audience) == (slug, audience)
        # No page tool answers an unknown person, a client or a held turn, owner or not.
        for nobody in (
            {"asker": None},
            {"client": True},
            {"hold": TurnHold("discord", "4241", client=False)},
        ):
            shut = await decide(slug="team", agent=named, **nobody)
            assert shut.needs_card and shut.title == "team", nobody
            assert shut.audience == "Everyone on the team, People already on the page", nobody
        # The held channel lets no page tool through, so nobody is asked: its own words.
        for client in (False, True):
            held = await decide(
                slug="votes", agent=named, hold=TurnHold("discord", "4241", client=client)
            )
            assert held.refusal == held_tool_refusal("artifact_publish") is not None
        await roles_store.set_workspace_role(
            db,
            tenant_id=world.tenant.id,
            account_id=mate.id,
            role="admin",
            granted_by_account_id=None,
        )
        assert (await decide(slug="closed", agent=named, asker=mate.id)).title == "Votes"


@pytest.mark.parametrize(
    ("asker", "access", "named"),
    [
        ("owner", "workspace", True),
        ("teammate", "workspace", True),
        ("chat admin", "workspace", True),
        ("outsider", "workspace", False),
        ("visitor", "workspace", False),
        ("suspended", "workspace", False),
        ("owner", "people", True),
        ("teammate", "people", False),
        ("chat admin", "people", True),
        ("owner", "locked", False),
        ("owner", "locked dm", True),
    ],
)
async def test_a_page_card_names_the_page_only_to_those_its_tools_answer(
    world: World, asker: str, access: str, named: bool
) -> None:
    """The card shows the stored title and readers to whoever a page tool would answer in the
    same turn, and to nobody else. Nor does it tell anyone else whose id they typed."""
    async with world.factory.begin() as db:
        mia = await make_web_person(
            db,
            tenant=world.tenant,
            account=await make_account(db, tenant=world.tenant),
            display_name="Mia",
        )
        guest, other = [await make_account(db, tenant=world.tenant) for _ in range(2)]
        for account, name, kind in ((guest, "Guest reader", "visitor"), (other, "Other", "asker")):
            if kind == "visitor" or asker == "visitor":
                await web_people.create_invited(
                    db,
                    person_id=uuid.uuid4(),
                    tenant_id=world.tenant.id,
                    account_id=account.id,
                    kind="visitor",
                    display_name=name,
                    workspace_name="Test Workspace",
                    email=f"{account.id}@example.com",
                    invite_id=None,
                    invited_by_account_id=world.account.id,
                )
        if asker == "outsider":
            await hold_audience(db, world.tenant.id)
            await link_discord_member(
                db, tenant_id=world.tenant.id, account_id=other.id, internal=False
            )
        elif asker != "owner":
            await make_platform_principal(
                db, tenant=world.tenant, account=other, platform="discord", external_id="other"
            )
        if asker == "suspended":
            person = await make_web_person(db, tenant=world.tenant, account=other)
            await web_people.update_person(db, person_id=person.id, status="suspended")
    locked = access.startswith("locked")
    shared = "people" if locked else access
    await put_page(world, access=shared, data="read", people=(guest.id,))
    if locked:
        await _lock(world, also=(guest.id,))
    auth = _chat(world)
    if asker != "owner":
        async with world.factory() as db:
            chats = await chat_identities(db, tenant_id=world.tenant.id, account_ids=[other.id])
        auth = replace(
            auth,
            account_id=other.id,
            platform_user_id=chats[other.id][1],
            is_admin=asker == "chat admin",
        )
    async with turn(world, dm=access.endswith("dm")) as origin_id:
        origin = (await person_call(world.runtime, world.auth, origin_id)).turn_origin
        assert origin is not None
        card = await hosted_page_publish_requires_approval(
            world.runtime, auth, origin, {"slug": "votes"}
        )
        invited = {"access": "people", "people": [str(mia.id), "new@example.com"]}
        same_page, new_page = [
            await hosted_page_publish_requires_approval(
                world.runtime, auth, origin, {"slug": slug, **invited}
            )
            for slug in ("votes", "fresh")
        ]
        try:
            await query_impl(
                world.runtime,
                auth,
                slug="votes",
                collection="votes",
                order_by=None,
                descending=False,
                limit=None,
            )
            answered = True
        except ToolError:
            answered = False

    assert answered is named, "the page tools' own answer"
    assert (card.title == "Votes") is named, card
    assert ("Guest reader" in card.audience) is named, card
    assert card.beyond_team
    assert ("Mia" in same_page.audience) is named, same_page
    member = asker not in {"outsider", "visitor", "suspended"}
    assert ("Mia" in new_page.audience) is member, new_page
    assert all(
        (str(mia.id) in c.audience) is not ("Mia" in c.audience) for c in (same_page, new_page)
    )
    assert "new@example.com" in same_page.audience and "new@example.com" in new_page.audience


#: What one asker asks of one of Ada's pages, and the start of what the page tools answer;
#: None where the change is theirs to make. `quiet` editors edit but may not share.
_ASKS: dict[str, tuple[str, str, dict[str, object], str | None]] = {
    "member_opens_a_team_page": ("mate", "workspace", {"access": "public"}, "Ask the owner"),
    "member_republishes_a_public_page": ("mate", "public", {}, "No page named"),
    "reader_opens_a_page_shared_with_them": ("mate", "people", {"access": "public"}, "No page"),
    "quiet_editor_opens_it": ("quiet", "workspace", {"access": "public"}, "Ask the owner"),
    "quiet_editor_adds_a_reader": ("quiet", "people", {"people": ["guest"]}, "Ask the owner"),
    "quiet_editor_invites_by_email": (
        "quiet",
        "people",
        {"people": ["new@example.com"]},
        "Ask the owner",
    ),
    "quiet_editor_drops_a_reader": ("quiet", "guest", {"people": []}, "Ask the owner"),
    "quiet_editor_adds_an_editor": ("quiet", "public", {"editors": ["mate"]}, "Ask the owner"),
    "quiet_editor_moves_the_expiry": (
        "quiet",
        "public",
        {"expires_in_days": 90},
        "Ask the owner",
    ),
    "quiet_editor_takes_a_new_link": ("quiet", "public", {"new_link": True}, "Ask the owner"),
    "quiet_editor_retitles": ("quiet", "public", {"title": "New"}, None),
    "quiet_editor_names_the_same_reader": (
        "quiet",
        "guest",
        {"people": ["guest@example.com"], "title": "New"},
        None,
    ),
    "editor_opens_it": ("editor", "workspace", {"access": "public"}, None),
    "owner_opens_it": ("owner", "workspace", {"access": "public"}, None),
    "admin_opens_it": ("admin", "workspace", {"access": "public"}, None),
    "outsider_opens_it": ("outsider", "workspace", {"access": "public"}, "Only members"),
    "outsider_asks_for_a_page_of_their_own": (
        "outsider",
        "none",
        {"access": "public"},
        "Only members",
    ),
    "owner_makes_a_guest_an_editor": (
        "owner",
        "workspace",
        {"editors": ["guest"]},
        "Only members can edit",
    ),
    "editor_shares_with_the_owners_guest": (
        "editor",
        "people",
        {"people": ["guest"]},
        "An admin needs to share",
    ),
    "owner_opens_a_page_that_saves_data": (
        "owner",
        "workspace",
        {"access": "public", "data": "write"},
        "A public page cannot write",
    ),
    "owner_opens_a_locked_page": ("owner", "locked", {"access": "public"}, "No page named"),
    "owner_opens_a_locked_page_from_their_dm": (
        "owner",
        "locked dm",
        {"access": "public"},
        "This page is locked",
    ),
    "owner_closes_a_locked_page_from_their_dm": (
        "owner",
        "locked dm",
        {"editors": []},
        None,
    ),
    "owner_closes_it_and_repeats_its_title": (
        "owner",
        "locked dm",
        {"editors": [], "title": " Votes "},
        None,
    ),
    "owner_retitles_a_locked_page": ("owner", "locked dm", {"title": "New"}, "This page is locked"),
    "owner_republishes_a_locked_page": (
        "owner",
        "locked dm",
        {"upload": "unused"},
        "This page is locked",
    ),
    "owner_changes_nothing": ("owner", "public", {"title": None}, "Nothing to change"),
    "owner_takes_a_link_to_a_team_page": (
        "owner",
        "guest",
        {"new_link": True, "title": None},
        "Only a public page has a link",
    ),
    "owner_closes_a_page_and_takes_its_new_link": (
        "owner",
        "public",
        {"new_link": True, "access": "workspace"},
        "Only a public page has a link",
    ),
    "owner_opens_a_page_and_takes_its_new_link": (
        "owner",
        "workspace",
        {"new_link": True, "access": "public"},
        None,
    ),
    "owner_emails_a_reader_of_a_team_page": (
        "owner",
        "workspace",
        {"people": ["new@example.com"]},
        "People are added by email",
    ),
    "owner_emails_no_real_address_on_a_team_page": (
        "owner",
        "workspace",
        {"people": ["new@nowhere"]},
        "People are added by email",
    ),
    "owner_emails_a_reader_of_a_new_team_page": (
        "owner",
        "none",
        {"people": ["new@example.com"]},
        "People are added by email",
    ),
    "owner_asks_for_a_new_page_with_no_upload": (
        "owner",
        "none",
        {"access": "public", "upload": None},
        "A new page needs an upload",
    ),
    "owner_asks_for_a_new_page_with_no_title": (
        "owner",
        "none",
        {"access": "public", "title": None},
        "A new page needs a title",
    ),
    "owner_gives_a_title_too_long": ("owner", "public", {"title": "x" * 500}, "A title is 1-"),
}


@pytest.mark.parametrize("case", list(_ASKS))
async def test_no_card_asks_for_a_page_change_the_page_tools_refuse(
    world: World, case: str
) -> None:
    """The decision before a card says no in the words the page tool itself uses, which a call
    signed in on the hub reaches with no card in the way."""
    asker, page, args, words = _ASKS[case]
    settings = world.runtime.settings
    settings.web = settings.web.model_copy(
        update={"google_client_id": "google", "google_client_secret": SecretStr("secret")}
    )
    accounts: dict[str, uuid.UUID] = {"owner": world.account.id}
    async with world.factory.begin() as db:
        for name in ("mate", "editor", "quiet", "admin", "outsider"):
            account = await make_account(db, tenant=world.tenant)
            await make_platform_principal(
                db, tenant=world.tenant, account=account, platform="discord", external_id=name
            )
            accounts[name] = account.id
        guest = await make_account(db, tenant=world.tenant)
        invited = await web_people.create_invited(
            db,
            person_id=uuid.uuid4(),
            tenant_id=world.tenant.id,
            account_id=guest.id,
            kind="visitor",
            display_name="Guest reader",
            workspace_name="Test Workspace",
            email="Guest@example.com",
            invite_id=None,
            invited_by_account_id=world.account.id,
        )
        # They sign in with the link Ada gave them, so it is hers to share with them.
        await web_identities.link_identity(
            db, person_id=invited.id, tenant_id=world.tenant.id, provider="discord",
            issuer="discord", subject="guest", label="guest", groups=(),
        )  # fmt: skip
        await roles_store.set_workspace_role(
            db,
            tenant_id=world.tenant.id,
            account_id=accounts["admin"],
            role="admin",
            granted_by_account_id=None,
        )
        if asker == "outsider":
            await hold_audience(db, world.tenant.id)
            await link_discord_member(
                db, tenant_id=world.tenant.id, account_id=accounts["outsider"], internal=False
            )
    people = {"people": (accounts["mate"],), "guest": (guest.id,), "locked": (guest.id,)}
    named = page.split()[0]
    if page != "none":
        await put_page(
            world,
            access="people" if named in people else named,
            people=people.get(named, ()),
            editors=(accounts[asker],) if asker in {"editor", "quiet"} else (),
            editors_can_share=asker != "quiet",
        )
    if named == "locked":
        await _lock(world, also=(guest.id,))
    args = {
        key: [str(invited.id) if v == "guest" else v for v in value]
        if isinstance(value, list)
        else value
        for key, value in args.items()
    }
    args = {"title": "Votes"} | ({"upload": "unused"} if page == "none" else {}) | args
    auth = replace(_chat(world), account_id=accounts[asker], platform_user_id=asker)
    if asker == "owner":
        auth = _chat(world)

    async with turn(world, dm=page.endswith("dm")) as origin_id:
        origin = (await person_call(world.runtime, world.auth, origin_id)).turn_origin
        assert origin is not None
        decided = await hosted_page_publish_requires_approval(
            world.runtime, auth, origin, {"slug": "votes", **args}
        )
        impl_args = {("access_mode" if k == "access" else k): v for k, v in args.items()}
        try:
            await publish_impl(
                world.runtime,
                auth,
                by=PersonCall(agent_id="agent-bound", origin=None),
                slug="votes",
                **impl_args,
            )
            said = None
        except ToolError as error:
            said = str(error)

    assert (said is None) is (words is None) and (said or "").startswith(words or ""), said
    assert decided.refusal == said, decided


async def test_a_member_with_no_chat_account_publishes_only_a_team_page_without_a_card(
    world: World,
) -> None:
    """They joined by email, and the web app is their only sign-in."""
    now = datetime.now(UTC)
    async with world.factory.begin() as db:
        account = await make_account(db, tenant=world.tenant)
        person = await make_web_person(db, tenant=world.tenant, account=account)
        await seed_access_policy(
            db,
            tenant_id=world.tenant.id,
            policy=TenantAccessPolicy(agent_channel_pins={"agent": ("4241",)}),
        )
        origin = await create_origin(
            db,
            tenant_id=world.tenant.id,
            account_id=account.id,
            platform="web",
            parent_channel_id=place_of(person.id),
            thread_id=f"web:{person.id}",
            responder_ma_agent_id="agent-bound",
            responder_name="agent",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            expires_at=now + timedelta(hours=1),
            now=now,
            sender_foreign=False,
            shared_channel=False,
            chat_session_id="web-grant",
        )
        await bind_origin_session(
            db,
            origin_id=origin.id,
            chat_session_id="web-grant",
            human_invocation=True,
        )
    auth = replace(
        world.auth, account_id=account.id, platform_user_id=None, chat_session_id="web-grant"
    )
    slot = await upload_url_impl(world.runtime, auth, "votes.html")
    async with world.factory.begin() as db:
        await store_upload_content(
            db, upload_token=slot.upload_url.rsplit("/", 1)[1], data=HTML.encode(), now=now
        )
    by = await person_call(world.runtime, auth, str(origin.id))

    page = await publish_impl(
        world.runtime, auth, by=by, slug="votes", upload=slot.upload, title="Votes"
    )
    assert (page.version, page.access) == (1, "workspace")
    with pytest.raises(ToolError, match="Ask me to publish it for the team"):
        await publish_impl(world.runtime, auth, by=by, slug="votes", access_mode="public")


@pytest.mark.parametrize("rules", [(), ("archive_note", "artifact_publish")], ids=["none", "rules"])
async def test_a_session_from_before_pages_asked_proves_every_card_but_a_pages(
    world: World, rules: tuple[str, ...]
) -> None:
    """Its other approvals keep working after the release. It never proves the page tool, unless
    the agent's own rule had that tool ask."""
    url = "https://os.example/mcp"
    agent = ma_agent(
        id="agent-before",
        tenant_id=world.tenant.id,
        tools=[
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            }
        ],
        mcp_servers=[{"name": "daimon-mcp", "type": "url", "url": url}],
    )
    safety = ToolSafetyPolicy(enabled=True, agent_rules=True)
    async with world.factory.begin() as db:
        for tool in rules:
            await set_rule(
                db,
                tenant_id=world.tenant.id,
                agent_id=agent.id,
                agent_name=agent.name,
                tool_key=f"daimon-mcp/{tool}",
                server_url=url,
                rule="ask",
                set_by="admin",
                actor=Subject(is_admin=True),
            )
    today = session_tools(
        agent,
        frozenset(),
        tool_safety=safety,
        public_url=url,
        asks_before_publishing=True,
        daimon_rule_tools=frozenset(rules),
    )[0].model_dump(mode="json")
    # As sent then: no page gate of its own, a rule's gates after the publish tools.
    late = sorted({*rules, "call_tool"}) if rules else []
    asked = {"enabled": True, "permission_policy": {"type": "always_ask"}}
    configs = [c for c in today["configs"] if c["name"] not in {*late, "artifact_publish"}]
    configs += [{"name": name, **asked} for name in late]
    sent = ma_agent(tools=[{**today, "configs": configs}]).tools
    session = ma_session(
        id="session-before",
        # MA leaves the session's own overrides out and reports the saved agent's tools.
        agent=ma_session_agent(id=agent.id, tools=agent.tools, mcp_servers=agent.mcp_servers),
        metadata=origin_stamp(channel_id="5241", thread_id="5242"),
    )
    snapshot = snapshot_from_created_session(
        session,
        env_sha256=None,
        env_file_id=None,
        repo_token_issued_at=None,
        vault_id=None,
        sent_skills=(),
    )
    async with world.factory.begin() as db:
        await create_thread_session(
            db,
            tenant_id=world.tenant.id,
            platform="discord",
            thread_id="5242",
            channel_id="5241",
            account_id=world.account.id,
            ma_session_id=session.id,
            ma_agent_id=agent.id,
            effective_config=snapshot.model_copy(update={"tools_sha256": hash_tools(sent)}),
        )
    router = MARouter()
    router.add_agent(agent)
    router.add_session(session)
    world.runtime.settings.tool_safety = safety
    async with (
        build_fake_anthropic(router.dispatch) as client,
        discord_turn_origin(
            world.factory,
            world.tenant,
            world.account,
            parent_channel_id="5241",
            thread_id="5242",
            responder_ma_agent_id=agent.id,
            responder_name=agent.name,
        ) as origin,
    ):
        world.runtime.client = client
        gaps = {
            tool: await _session_gate.session_card_gap(
                world.runtime, world.auth, origin, tool_name=tool
            )
            for tool in ("publish_report", "artifact_publish")
        }

    page = None if rules else "session_not_gated"
    assert gaps == {"publish_report": None, "artifact_publish": page}


async def test_a_routine_may_query_and_write_but_not_publish(world: World) -> None:
    """A turn no person's message started is refused publishing; list, query and write
    need no origin and work."""
    await put_page(world)
    async with turn(world, human=False) as origin_id:
        with pytest.raises(ToolError, match="Only a person in this conversation"):
            await person_call(world.runtime, world.auth, origin_id)
        # A credential that only names a card, or another card's run, is no press.
        claimed = replace(world.auth, confirmed_call_id=uuid.uuid4())
        for consumed in (None, uuid.uuid4()):
            token = host_confirmed_call.set(consumed)
            try:
                with pytest.raises(ToolError, match="Only a person in this conversation"):
                    await person_call(world.runtime, claimed, origin_id)
            finally:
                host_confirmed_call.reset(token)
    _, workflow_auth = await _run(world, sealed=False)
    async with turn(world, human=True) as origin_id:
        with pytest.raises(ToolError, match="signed conversation grant from this active reply"):
            await person_call(world.runtime, workflow_auth, origin_id)

    written = await write_impl(
        world.runtime,
        world.auth,
        slug="votes",
        collection="votes",
        doc_id="a",
        data={"choice": "yes"},
        mode="set",
    )
    assert written.revision == 1 and not written.deleted
    seen = await query_impl(
        world.runtime,
        world.auth,
        slug="votes",
        collection="votes",
        order_by=None,
        descending=False,
        limit=None,
    )
    assert "untrusted" in seen and json.dumps({"choice": "yes"}) in seen, seen
    assert [p.slug for p in (await list_impl(world.runtime, world.auth)).pages] == ["votes"]


async def test_a_caller_the_workspace_does_not_admit_is_refused(world: World) -> None:
    """A suspended person can use no page tool nor be named on a page, a member cannot use
    a page that is only for other people (it reads as missing), and only those who manage
    a page read its older versions."""
    await put_page(world, access="people")
    async with world.factory.begin() as db:
        stranger = await make_account(db, tenant=world.tenant)
        theirs = await make_web_person(
            db, tenant=world.tenant, account=stranger, email="b@example.com"
        )
        for html in (HTML, "<p>2</p>"):
            await store.publish(
                db,
                tenant_id=world.tenant.id,
                agent_id="agent-bound",
                account_id=stranger.id,
                is_admin=False,
                slug="notes",
                title="Notes",
                html=html,
                change=PageChange(),
                origin=None,
                new_link=False,
                now=datetime.now(UTC),
                limits=LIMITS,
            )
    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        current = await source_impl(world.runtime, world.auth, by=by, slug="notes", version=None)
        with pytest.raises(ToolError, match="older versions"):
            await source_impl(world.runtime, world.auth, by=by, slug="notes", version=1)
    assert current.version == 2
    assert not any(
        p.visible_outside_workspace for p in (await list_impl(world.runtime, world.auth)).pages
    )
    other = auth_identity(stranger.id, world.tenant.id, role=Role.USER, platform="discord")
    with pytest.raises(ToolError, match="No page named 'votes'"):
        await query_impl(
            world.runtime,
            other,
            slug="votes",
            collection="votes",
            order_by=None,
            descending=False,
            limit=None,
        )

    async with turn(world) as origin_id:
        async with world.factory.begin() as db:
            await web_people.update_person(db, person_id=theirs.id, status="suspended")
        with pytest.raises(ToolError, match="Not a person in the app"):
            await publish_impl(
                world.runtime,
                world.auth,
                by=await person_call(world.runtime, world.auth, origin_id),
                slug="votes",
                people=[str(theirs.id)],
            )

    async with world.factory.begin() as db:
        await web_people.update_person(db, person_id=world.person_id, status="suspended")
    with pytest.raises(ToolError, match="Only members can use pages"):
        await list_impl(world.runtime, world.auth)


async def test_create_watch_on_a_page_enrolls_a_key_the_page_host_derives(
    world: World, monkeypatch
) -> None:
    """`create_watch(source="page_event")` binds the page and enrolls a key that the page
    host's derivation reproduces, so an event signed with it is accepted."""
    await put_page(world, events=True)
    monkeypatch.setattr(
        _session_gate,
        "retrieve_session",
        AsyncMock(
            return_value=ma_session(
                agent=ma_session_agent(
                    id="agent-bound",
                    tools=[
                        {
                            "type": "mcp_toolset",
                            "mcp_server_name": "daimon-mcp",
                            "default_config": {
                                "enabled": True,
                                "permission_policy": {"type": "always_allow"},
                            },
                            "configs": [
                                {
                                    "name": "create_watch",
                                    "enabled": True,
                                    "permission_policy": {"type": "always_ask"},
                                }
                            ],
                        }
                    ],
                )
            )
        ),
    )
    async with turn(world) as origin_id:
        made = await watch_tools.create_watch_impl(
            world.runtime,
            world.auth,
            origin_context_id=origin_id,
            instructions="Tally the votes.",
            source="page_event",
            page="votes",
        )
        with pytest.raises(ToolError, match="Name the page"):
            await watch_tools.create_watch_impl(
                world.runtime,
                world.auth,
                origin_context_id=origin_id,
                instructions="Tally the votes.",
                source="page_event",
            )

    assert made.source == "page_event" and made.key_id is not None
    now = datetime.now(UTC)
    async with world.factory.begin() as db:
        artifact = await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")
        assert artifact is not None
        assert await watches.live_key_id(db, made.watch_id, now=now) == made.key_id
        key = page_event_key((CRYPTO_KEY,), made.watch_id, made.key_id)
        assert key is not None
        event = sign_page_event(
            key=key,
            watch_id=made.watch_id,
            page_id=artifact.id,
            key_id=made.key_id,
            body=b"{}",
            now=now,
        )
        assert await watches.accept_page_event(db, event, key=key) is not None


async def test_query_reads_one_document_with_who_changed_it_and_its_revision(world: World) -> None:
    """Each document carries `updated_by` and `revision`; `doc_id` reads just that one."""
    await put_page(world)
    for doc_id in ("a", "b"):
        await write_impl(
            world.runtime,
            world.auth,
            slug="votes",
            collection="votes",
            doc_id=doc_id,
            data={"choice": doc_id},
            mode="set",
        )
    seen = await query_impl(
        world.runtime,
        world.auth,
        slug="votes",
        collection="votes",
        order_by=None,
        descending=False,
        limit=None,
        doc_id="b",
    )
    body = json.loads(html.unescape(seen).splitlines()[-2])["documents"]
    assert [(d["id"], d["updated_by"], d["revision"]) for d in body] == [("b", "agent", 2)], body


async def test_a_batch_is_fenced_by_the_revision_it_read(world: World) -> None:
    """`writes` land all or none under one revision; a stale `if_revision` saves nothing."""
    await put_page(world)
    rows = [BatchWrite(collection="votes", doc_id=n, data={"n": n}) for n in "ab"]

    async def write(**kw: object) -> int:
        return (await write_impl(world.runtime, world.auth, slug="votes", **kw)).revision  # type: ignore[arg-type]

    assert await write(writes=rows, if_revision=0) == 1
    with pytest.raises(ToolError, match="revision 1, not 0"):
        await write(collection="votes", doc_id="c", data={}, if_revision=0)
    with pytest.raises(ToolError, match="not both"):
        await write(writes=rows, collection="votes", doc_id="c", data={})
    assert await write(collection="_feed", doc_id="f", data={"n": 1}, if_revision=1) == 2


async def _lock(
    world: World, writer: LockWriter | None = None, *, also: tuple[uuid.UUID, ...] = ()
) -> None:
    """Lock `votes` for the member and the `also` accounts."""
    reader = LockReader(
        email="ada@example.com", google_sub="sub", discord_id="123", account_id=world.account.id
    )
    guests = tuple(
        LockReader(email=f"g{n}@example.com", google_sub=f"g{n}", discord_id=f"9{n}", account_id=a)
        for n, a in enumerate(also)
    )
    async with world.factory.begin() as db:
        page = await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")
        assert page is not None
        lock = PageLock(
            readers=(reader, *guests),
            until=datetime.now(UTC) + timedelta(days=1),
            version=1,
            writer=writer,
        )
        await store.set_lock(db, page, lock, now=datetime.now(UTC))


def _chat(world: World) -> AuthIdentity:
    """The member's chat credential, for the turn `turn` opens."""
    return auth_identity(
        world.account.id,
        world.tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="123",
        chat_session_id="grant",
        chat_agent_id=derive_agent_uuid(tenant_id=world.tenant.id, ma_agent_id="agent-bound"),
    )


async def _run(world: World, *, sealed: bool) -> tuple[LockWriter, AuthIdentity]:
    """A live, running run of a new workflow version, as the member, and its pin."""
    spec = {"name": "Feed", "visibility": "private", "sealed": sealed}
    async with world.factory.begin() as db:
        flow = await workflows.create_workflow(
            db, tenant_id=world.tenant.id, owner_account_id=world.account.id, name="F", spec=spec
        )
        version = await workflows.publish_version(
            db,
            tenant_id=world.tenant.id,
            workflow_id=flow.id,
            spec=spec,
            spec_hash="h",
            source="web",
            published_by=world.account.id,
        )
        run = await workflow_runs.create_run(
            db,
            tenant_id=world.tenant.id,
            workflow_id=flow.id,
            version=version.number,
            mode="live",
            run_as_account_id=world.account.id,
            triggered_by={"kind": "person"},
            trigger_kind="manual",
            trigger_key="k",
            inputs={},
            budget_usd=Decimal(1),
            deadline_at=None,
        )
        await workflow_runs.update_run(db, run.id, status="running")
    auth = auth_identity(world.account.id, world.tenant.id, role=Role.USER, workflow_run_id=run.id)
    return LockWriter(workflow_id=flow.id, version=version.number), auth


async def test_a_locked_page_serves_its_reader_in_their_dm_or_its_pinned_writer_only(
    world: World,
) -> None:
    """A lock closes the page to tools but for its reader's own DM and a live run of the
    sealed, private workflow version it pins, run as that reader."""
    await put_page(world, access="people")
    sealed, sealed_run = await _run(world, sealed=True)
    _, open_run = await _run(world, sealed=False)

    async def write(auth: AuthIdentity) -> int:
        written = await write_impl(
            world.runtime, auth, slug="votes", collection="_feed", doc_id="f", data={}
        )
        return written.revision

    chat = _chat(world)
    await _lock(world)
    with pytest.raises(ToolError, match="No page named"):
        await write(chat)
    async with turn(world) as _:
        with pytest.raises(ToolError, match="No page named"):
            await write(chat)
    async with turn(world, dm=True, human=False, attended=False) as _:
        with pytest.raises(ToolError, match="No page named"):
            await write(chat)  # the reader's DM routine or timer
    async with turn(world, dm=True) as _:
        assert await write(chat) == 1, "the reader's own DM"
    with pytest.raises(ToolError, match="No page named"):
        await write(sealed_run)
    await _lock(world, sealed)
    assert await write(sealed_run) == 2, "the pinned writer"
    with pytest.raises(ToolError, match="No page named"):
        await write(open_run)


async def _member(world: World) -> uuid.UUID:
    async with world.factory.begin() as db:
        return (await make_account(db, tenant=world.tenant)).id


@pytest.mark.parametrize("operation", ["publish", "transfer"])
async def test_page_write_waits_for_current_role(
    world: World, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    bind = world.factory.kw["bind"]
    assert isinstance(bind, AsyncConnection)
    sessions = async_sessionmaker(bind.engine, expire_on_commit=False)
    monkeypatch.setattr(world.runtime, "session_factory", sessions)
    other = await _member(world)
    async with world.factory.begin() as db:
        recipient = await make_web_person(
            db, tenant=world.tenant, account=await make_account(db, tenant=world.tenant)
        )
        page = await store.publish(
            db,
            tenant_id=world.tenant.id,
            agent_id="agent-bound",
            account_id=other if operation == "publish" else world.account.id,
            is_admin=False,
            slug="votes",
            title="Votes",
            html=HTML,
            change=PageChange(
                editors=(world.account.id,)
                if operation == "publish"
                else (other, recipient.account_id)
            ),
            origin=None,
            new_link=False,
            now=datetime.now(UTC),
            limits=LIMITS,
        )

    async def write() -> None:
        by = PersonCall(agent_id="agent-bound", origin=None)
        with pytest.raises(ToolError, match="Ask|No page"):
            if operation == "publish":
                await publish_impl(world.runtime, world.auth, by=by, slug="votes", title="Changed")
            else:
                await transfer_impl(
                    world.runtime, world.auth, by=by, slug="votes", person=str(recipient.id)
                )

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, sessions.begin() as holder:
        if operation == "publish":
            await store.update_settings(
                holder,
                page,
                PageChange(editors=()),
                account_id=other,
                role="owner",
                now=datetime.now(UTC),
            )
        else:
            await store.transfer(
                holder, page, to_account_id=other, role="owner", now=datetime.now(UTC)
            )

        request = tasks.create_task(write())
        while not request.done() and not await holder.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                "AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
            )
        ):
            pass
        assert not request.done(), "the write must wait for the page update to commit"

    async with world.factory() as db:
        saved = await store.get(db, page.id)
        assert saved is not None
        assert saved.title == "Votes" and saved.owner_account_id == other


async def test_sources_go_only_to_a_locked_page_and_each_reader_must_read_each_one(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write drawn from channels lands only on a locked page, when each of its readers can
    read each channel now; each channel is asked once per reader, and nothing is written
    otherwise."""
    await put_page(world, access="people")
    guest = await _member(world)
    readable = {"4241"}
    asked: list[tuple[uuid.UUID, str]] = []

    def member_reads(*_: object) -> object:
        async def may_read(account: uuid.UUID, channel: str) -> bool | None:
            asked.append((account, channel))
            return channel in readable

        return may_read

    monkeypatch.setattr(artifact_tools, "member_reads", member_reads)
    chat = _chat(world)

    async def write(*sources: str) -> int:
        written = await write_impl(
            world.runtime, chat, slug="votes", collection="v", doc_id="a", data={}, sources=sources
        )
        return written.revision

    await _lock(world, also=(guest,))
    async with turn(world, dm=True) as _:
        assert await write("4241", "4241") == 1
        assert sorted(asked) == sorted({(a, "4241") for a in (world.account.id, guest)}), (
            "a channel named twice is asked once per reader"
        )
        with pytest.raises(ToolError, match="cannot read every source"):
            await write("4241", "9999")
        monkeypatch.setattr(artifact_tools, "MAX_SOURCE_READERS", 1)
        with pytest.raises(ToolError, match="at most"):
            await write("4241")
        monkeypatch.setattr(artifact_tools, "MAX_SOURCE_READERS", 50)
        assert await write("4241") == 2, "the refused writes saved nothing"
    await put_page(world, slug="open", access="people")
    with pytest.raises(ToolError, match="locked pages"):
        await write_impl(
            world.runtime, world.auth, slug="open", collection="v", doc_id="a", data={},
            sources=["4241"],
        )  # fmt: skip


async def test_sources_are_checked_before_the_write_and_fail_when_the_readers_change_or_time_out(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The check runs outside the write's transaction, so a reader added while it runs makes
    the write refuse; one the platform does not answer in time refuses it too."""
    await put_page(world, access="people")
    guest, late = await _member(world), await _member(world)
    await _lock(world, also=(guest,))
    chat = _chat(world)
    slow = False
    cancelled = asyncio.Event()
    loop = asyncio.get_running_loop()
    tick = loop.time()

    def member_reads(*_: object) -> object:
        async def may_read(account: uuid.UUID, _channel: str) -> bool:
            nonlocal tick
            if account != guest:
                return True
            if not slow:
                await _lock(world, also=(guest, late))
                return True

            late_answer = asyncio.Event()
            tick += 0.051
            loop.call_at(tick, late_answer.set)
            try:
                await late_answer.wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
            pytest.fail("the source check accepted a late answer")

        return may_read

    monkeypatch.setattr(artifact_tools, "member_reads", member_reads)
    monkeypatch.setattr(artifact_tools, "SOURCE_CHECK_TIMEOUT", None)

    async def write() -> Written:
        return await write_impl(
            world.runtime, chat, slug="votes", collection="v", doc_id="a", data={}, sources=["4241"]
        )

    async with turn(world, dm=True):
        with pytest.raises(ToolError, match="readers changed"):
            await write()

        slow = True
        tick = loop.time()
        with monkeypatch.context() as clock:
            clock.setattr(loop, "time", lambda: tick)
            clock.setattr(artifact_tools, "SOURCE_CHECK_TIMEOUT", 0.05)
            with pytest.raises(ToolError, match="cannot read every source") as refused:
                await write()
        assert isinstance(refused.value.__cause__, TimeoutError)
        assert cancelled.is_set()
    async with world.factory() as db:
        page = await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")
    assert page is not None and page.data_revision == 0, "nothing was written"


@pytest.mark.parametrize("operation", ["write_doc", "write_docs", "delete_doc"])
async def test_source_reader_validation_waits_for_the_page_row(
    world: World, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    await put_page(world, access="people")
    await _lock(world)
    added = await _member(world)
    bind = world.factory.kw["bind"]
    assert isinstance(bind, AsyncConnection)
    sessions = async_sessionmaker(bind.engine, expire_on_commit=False)
    monkeypatch.setattr(world.runtime, "session_factory", sessions)

    async def unauthorized_mutation(*_args: object, **_kwargs: object) -> None:
        pytest.fail("the document store was called before reader validation finished")

    monkeypatch.setattr(store, operation, unauthorized_mutation)

    async def member_can_read(_account: uuid.UUID, _channel: str) -> bool:
        return True

    monkeypatch.setattr(artifact_tools, "member_reads", lambda *_: member_can_read)

    async def write() -> None:
        args = (
            {"writes": [BatchWrite(collection="v", doc_id="a", data={})]}
            if operation == "write_docs"
            else {
                "collection": "v",
                "doc_id": "a",
                "data": None if operation == "delete_doc" else {},
            }
        )
        with pytest.raises(ToolError, match="readers changed"):
            await write_impl(world.runtime, _chat(world), slug="votes", sources=["4241"], **args)

    async with (
        turn(world, dm=True),
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        sessions.begin() as editor,
    ):
        page = await store.get_by_slug(editor, tenant_id=world.tenant.id, slug="votes")
        assert page is not None and page.lock is not None
        new_reader = LockReader(
            email="added@example.com", google_sub="added", discord_id="456", account_id=added
        )
        updated_lock = page.lock.model_copy(update={"readers": (*page.lock.readers, new_reader)})
        await store.set_lock(editor, page, updated_lock, now=datetime.now(UTC))
        editor_pid = await editor.scalar(text("SELECT pg_backend_pid()"))

        request = tasks.create_task(write())
        async with sessions() as observer:
            while not request.done() and not await observer.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                    "AND :editor = ANY(pg_blocking_pids(pid)))"
                ),
                {"editor": editor_pid},
            ):
                await asyncio.sleep(0)
        assert not request.done()

    async with sessions() as db:
        page = await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")
        assert page is not None and page.data_revision == 0


async def test_two_locked_page_edits_finish_with_two_connections(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    await put_page(world, access="people")
    await _lock(world)
    bind = world.factory.kw["bind"]
    assert isinstance(bind, AsyncConnection)
    schema = isolated_test_schema(bind.engine)
    assert schema is not None

    class TwoConnections(AsyncAdaptedQueuePool):
        def _do_get(self):
            assert self.checkedout() < self.size(), (
                "a page edit tried to check out a third connection"
            )
            return super()._do_get()

    engine = build_test_engine(
        bind.engine.url.render_as_string(hide_password=False),
        schema,
        poolclass=TwoConnections,
        pool_size=2,
        max_overflow=0,
    )
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(world.runtime, "session_factory", sessions)
    locked = asyncio.Event()
    release = asyncio.Event()
    holder_pid: int | None = None
    check_role = artifact_tools._lock_role

    async def pause_first(runtime, db, auth, artifact, lock):
        nonlocal holder_pid
        if not locked.is_set():
            holder_pid = await db.scalar(text("SELECT pg_backend_pid()"))
            locked.set()
            await release.wait()
        return await check_role(runtime, db, auth, artifact, lock)

    monkeypatch.setattr(artifact_tools, "_lock_role", pause_first)

    async def write(doc_id: str) -> Written:
        return await write_impl(
            world.runtime, _chat(world), slug="votes", collection="v", doc_id=doc_id, data={}
        )

    try:
        async with turn(world, dm=True), asyncio.timeout(4), asyncio.TaskGroup() as tasks:
            first = tasks.create_task(write("a"))
            await locked.wait()
            assert holder_pid is not None
            second = tasks.create_task(write("b"))
            async with world.factory() as observer:
                while not second.done() and not await observer.scalar(
                    text(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                        "AND :holder = ANY(pg_blocking_pids(pid)))"
                    ),
                    {"holder": holder_pid},
                ):
                    await asyncio.sleep(0)
            assert not second.done()
            release.set()
        assert (first.result().revision, second.result().revision) == (1, 2)
    finally:
        await engine.dispose()


async def test_a_note_is_written_for_the_callers_own_account_only(world: World) -> None:
    """A manager's agent writes `_notes/<its person>`, single or in a batch, never another
    account's note."""
    await put_page(world, access="people")
    other = await _member(world)
    note = {"title": "Files", "items": [{"text": "Brief", "url": "https://example.org/b"}]}

    async def write(account: uuid.UUID, *, batch: bool) -> int:
        spot = {"collection": "_notes", "doc_id": str(account)}
        extra = {"writes": [BatchWrite(**spot, data=note)]} if batch else {**spot, "data": note}
        return (await write_impl(world.runtime, world.auth, slug="votes", **extra)).revision  # type: ignore[arg-type]

    for batch in (False, True):
        with pytest.raises(ToolError, match="your own account"):
            await write(other, batch=batch)
    assert await write(world.account.id, batch=False) == 1
    assert await write(world.account.id, batch=True) == 2


async def test_a_locked_page_is_reached_by_no_admin_and_no_manager_who_is_not_a_reader(
    world: World,
) -> None:
    """An admin's token has no standing on a locked page, and a manager the lock does not
    name (as after a reader was removed) gets none in their DM."""
    await put_page(world, access="people")
    await _lock(world)
    admin = await _admin_token(world, "artifacts:data")
    with pytest.raises(ToolError, match="No page named"):
        await write_impl(
            world.runtime, admin, slug="votes", collection="_feed", doc_id="f", data={}
        )
    assert (await list_impl(world.runtime, admin)).pages == [], "nor does it list it"

    async with world.factory.begin() as db:
        await db.execute(
            text(
                "UPDATE artifacts SET lock = jsonb_set(lock, '{readers}', '[]') WHERE slug = 'votes'"
            )
        )
    async with turn(world, dm=True) as _:
        with pytest.raises(ToolError, match="No page named"):
            await write_impl(
                world.runtime, _chat(world), slug="votes", collection="_feed", doc_id="f", data={}
            )


async def test_a_locked_page_lists_and_changes_settings_only_where_its_readers_dm_is(
    world: World,
) -> None:
    """A reader who manages the page asks in a thread: `artifact_list` omits the page and
    a settings-only `artifact_publish` reads it as missing. In their own DM both work."""
    await put_page(world, access="people")
    await _lock(world)
    chat = _chat(world)
    by = PersonCall(agent_id="agent-bound", origin=None)

    async def settings() -> object:
        return await publish_impl(world.runtime, chat, by=by, slug="votes", title="Votes")

    async with turn(world) as _:
        assert (await list_impl(world.runtime, chat)).pages == [], "not in a thread"
        with pytest.raises(ToolError, match="No page named"):
            await settings()
    async with turn(world, dm=True) as _:
        assert [p.slug for p in (await list_impl(world.runtime, chat)).pages] == ["votes"]
        assert await settings()


async def test_an_agent_shares_by_email_only_where_google_sign_in_is_on(world: World) -> None:
    """An email in `people` invites a visitor as the Share dialog does; without Google
    sign-in nobody could open it, so it is refused."""
    await put_page(world, access="people")
    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        with pytest.raises(ToolError, match="needs Google sign-in"):
            await publish_impl(world.runtime, world.auth, by=by, slug="votes", people=["g@x.org"])
        web = world.runtime.settings.web.model_copy(
            update={"google_client_id": "id", "google_client_secret": SecretStr("s")}
        )
        world.runtime.settings = world.runtime.settings.model_copy(update={"web": web})
        page = await publish_impl(
            world.runtime, world.auth, by=by, slug="votes", people=["Guest@Example.com"]
        )
    async with world.factory() as db:
        found = await web_people.list_people(db, tenant_id=world.tenant.id, search="guest@")
    assert [p.id for p in page.people] == [p.id for p in found], (page.people, found)
    assert [p.email for p in found] == ["guest@example.com"], "a new visitor, lowercased"


async def test_a_members_agent_follows_the_collection_rules_a_manager_is_free_of(
    world: World,
) -> None:
    """Tools act as their person: a member's agent reads only that member's documents of
    an `own` collection and cannot write another's, while the page's owner sees all."""
    await put_page(world, collection_rules={"votes": CollectionRule(read="own", write="own")})
    for doc_id in ("ada", "bob"):
        await write_impl(
            world.runtime,
            world.auth,
            slug="votes",
            collection="votes",
            doc_id=doc_id,
            data={"by": doc_id},
            mode="set",
        )
    async with world.factory.begin() as db:
        member = await make_account(db, tenant=world.tenant)
        await make_platform_principal(
            db, platform="discord", external_id="456", tenant=world.tenant, account=member
        )
        await store.write_doc(
            db,
            (await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")),  # type: ignore[arg-type]
            "votes",
            "mine",
            DocumentWrite(data={"by": "member"}),
            by="member",
            account_id=member.id,
            rule=None,
            now=datetime.now(UTC),
            limits=LIMITS,
        )
    theirs = auth_identity(
        member.id,
        world.tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="456",
        external_id=world.tenant.external_id,
        chat_session_id="grant",
    )

    async def ids(auth: AuthIdentity, doc_id: str | None = None) -> list[str]:
        seen = await query_impl(
            world.runtime,
            auth,
            slug="votes",
            collection="votes",
            order_by=None,
            descending=False,
            limit=None,
            doc_id=doc_id,
        )
        return [d["id"] for d in json.loads(html.unescape(seen).splitlines()[-2])["documents"]]

    assert sorted(await ids(world.auth)) == ["ada", "bob", "mine"], "a manager reads all"
    assert await ids(theirs) == ["mine"], "a member reads only their own"
    assert await ids(theirs, "ada") == [], "and not another's by id"
    with pytest.raises(ToolError, match="only their own"):
        await write_impl(
            world.runtime,
            theirs,
            slug="votes",
            collection="votes",
            doc_id="ada",
            data={"by": "member"},
            mode="set",
        )


async def test_a_members_agent_deletes_only_what_the_collection_rule_lets_it(
    world: World,
) -> None:
    """A delete is a write: under `write: own` a member's agent removes only that member's
    document, under `write: none` none, while the page's owner removes any."""
    await put_page(
        world,
        collection_rules={
            "own": CollectionRule(write="own"),
            "frozen": CollectionRule(write="none"),
        },
    )
    async with world.factory.begin() as db:
        member = await make_account(db, tenant=world.tenant)
        await make_platform_principal(
            db, platform="discord", external_id="456", tenant=world.tenant, account=member
        )
        page = await store.get_by_slug(db, tenant_id=world.tenant.id, slug="votes")
        assert page is not None
        for collection, doc_id, account in (
            ("own", "ada", world.account),
            ("own", "mine", member),
            ("frozen", "mine", member),
        ):
            await store.write_doc(
                db,
                page,
                collection,
                doc_id,
                DocumentWrite(data={"by": doc_id}),
                by="member",
                account_id=account.id,
                rule=None,
                now=datetime.now(UTC),
                limits=LIMITS,
            )
    theirs = auth_identity(
        member.id,
        world.tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="456",
        external_id=world.tenant.external_id,
        chat_session_id="grant",
    )

    async def delete(auth: AuthIdentity, collection: str, doc_id: str) -> Written:
        return await write_impl(
            world.runtime,
            auth,
            slug="votes",
            collection=collection,
            doc_id=doc_id,
            data=None,
            mode="set",
        )

    with pytest.raises(ToolError, match="only their own"):
        await delete(theirs, "own", "ada")
    with pytest.raises(ToolError, match="read-only"):
        await delete(theirs, "frozen", "mine")
    assert (await delete(theirs, "own", "mine")).deleted, "a member removes their own"
    assert (await delete(world.auth, "own", "ada")).deleted, "the owner removes any"
    assert (await delete(world.auth, "frozen", "mine")).deleted, "and under a read-only rule"


async def test_a_turn_an_outside_pages_event_woke_cannot_write_to_an_outside_page(
    world: World, monkeypatch
) -> None:
    """Only a turn no person started is checked; it may still write to a workspace page."""
    await put_page(world, slug="board")
    await put_page(world, access="public")
    monkeypatch.setattr(store, "woken_by_outside_page", AsyncMock(return_value=True))

    async def write(slug: str) -> object:
        return await write_impl(
            world.runtime,
            world.auth,
            slug=slug,
            collection="votes",
            doc_id="a",
            data={"n": 1},
            mode="set",
        )

    async with turn(world, human=False):
        with pytest.raises(ToolError, match="cannot write to such a page"):
            await write("votes")
        assert await write("board"), "a workspace page takes the write"
    async with turn(world):
        assert await write("votes"), "a person's own turn is not checked"


async def test_an_agent_shares_a_visitor_only_the_person_who_invited_them_may_add(
    world: World,
) -> None:
    """A page's settings change through the agent holds the rule the app holds: a visitor
    another member invited is added by that member or an admin, not by anyone else, even once
    they sign in with Google alone. A guest with no invite, pinned or not, holds no link, so
    any sharer adds them."""
    await put_page(world, access="people")
    async with world.factory.begin() as db:
        stranger = await make_account(db, tenant=world.tenant)
        theirs, mine = [
            await web_people.create_invited(
                db,
                person_id=uuid.uuid4(),
                tenant_id=world.tenant.id,
                account_id=(await make_account(db, tenant=world.tenant)).id,
                kind="visitor",
                display_name=name,
                workspace_name="Acme",
                email=f"{name}@example.com",
                invite_id=uuid.uuid4(),
                invited_by_account_id=inviter.id,
            )
            for name, inviter in (("theirs", stranger), ("mine", world.account))
        ]
        google, imported = [
            await web_people.create_guest(
                db, tenant_id=world.tenant.id, email=f"{name}@example.com", invited_by=stranger.id
            )
            for name in ("google", "imported")
        ]
        for person in (theirs, google):
            await web_identities.link_identity(
                db,
                tenant_id=world.tenant.id,
                person_id=person.id,
                provider="google",
                issuer="",
                subject=f"sub-{person.id}",
                label=person.email or "",
                groups=(),
            )
    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        with pytest.raises(ToolError, match="An admin needs to share with theirs@example.com"):
            await publish_impl(
                world.runtime, world.auth, by=by, slug="votes", people=[str(theirs.id)]
            )
        page = await publish_impl(
            world.runtime,
            world.auth,
            by=by,
            slug="votes",
            people=[str(mine.id), str(google.id), str(imported.id)],
        )
    assert {p.id for p in page.people} == {mine.id, google.id, imported.id}, (
        "theirs alone stays bound"
    )


async def test_a_chat_member_who_never_opened_the_app_may_be_an_editor(world: World) -> None:
    """A member known only by their chat id is accepted; a stranger's id is not."""
    await put_page(world)
    async with world.factory.begin() as db:
        chatter = await make_account(db, tenant=world.tenant)
        await make_platform_principal(
            db, platform="discord", external_id="456", tenant=world.tenant, account=chatter
        )
    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        page = await publish_impl(
            world.runtime, world.auth, by=by, slug="votes", editors=["<@456>"]
        )
        with pytest.raises(ToolError, match="Not a person in the app"):
            await publish_impl(world.runtime, world.auth, by=by, slug="votes", editors=["789"])
    assert [e.id for e in page.editors] == [chatter.id], page.editors


async def test_a_hub_client_publishes_as_its_person_where_pages_are_on(
    world: World, monkeypatch
) -> None:
    """A hub call needs no chat turn: it publishes as the signed-in person, under the agent
    it names, and is refused where that agent has pages off."""
    on = SimpleNamespace(on=True)
    monkeypatch.setattr(artifact_tools, "feature_in", AsyncMock(return_value=on))
    slot = await upload_url_impl(world.runtime, world.auth, "votes.html")
    async with world.factory.begin() as db:
        await store_upload_content(
            db,
            upload_token=slot.upload_url.rsplit("/", 1)[1],
            data=HTML.encode(),
            now=datetime.now(UTC),
        )
    by = await hub_call(world.runtime, world.auth, "agent-bound", "artifact_list")
    page = await publish_impl(
        world.runtime, world.auth, by=by, slug="votes", upload=slot.upload, title="Votes"
    )
    assert page.owner is not None and page.owner.id == world.person_id, page.owner

    on.on = False
    with pytest.raises(ToolError, match="Pages are off"):
        await hub_call(world.runtime, world.auth, "agent-bound", "artifact_list")
    on.on = True
    world.runtime.settings = world.runtime.settings.model_copy(
        update={"artifact_pages": ArtifactPagesSettings(workspaces=(uuid.uuid4(),))}
    )
    with pytest.raises(ToolError) as absent:
        await hub_call(world.runtime, world.auth, "agent-bound", "artifact_list")
    assert str(absent.value) == "artifact_list isn't available here. Nothing was done."


async def _hold_with_outsider(world: World) -> uuid.UUID:
    """`audience_hold` on, the world's member inside it, and a guest on Discord who is not."""
    async with world.factory.begin() as db:
        await hold_audience(db, world.tenant.id)
        await upsert_member(
            db,
            tenant_id=world.tenant.id,
            platform_user_id="123",
            is_admin=False,
            now=datetime.now(UTC),
            role_ids=[INTERNAL_ROLE],
        )
        guest = await make_account(db, tenant=world.tenant)
        await link_discord_member(
            db, tenant_id=world.tenant.id, account_id=guest.id, internal=False, discord_id="456"
        )
    return guest.id


async def test_an_outsider_opens_pages_as_a_visitor_and_is_no_editor(world: World) -> None:
    """Where the audience is held, a Discord guest has no page tool, is named a reader but
    never an editor, and the page then shows it is open to people outside the workspace."""
    await put_page(world)
    guest = await _hold_with_outsider(world)
    outsider = auth_identity(guest, world.tenant.id, role=Role.USER, platform="discord")
    with pytest.raises(ToolError, match="Only members can use pages"):
        await list_impl(world.runtime, outsider)
    with pytest.raises(ToolError, match="Only members can use pages"):
        await write_impl(
            world.runtime,
            outsider,
            slug="votes",
            collection="votes",
            doc_id="a",
            data={"n": 1},
            mode="set",
        )
    assert [p.slug for p in (await list_impl(world.runtime, world.auth)).pages] == ["votes"]
    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        for refused in (
            publish_impl(world.runtime, world.auth, by=by, slug="votes", editors=["<@456>"]),
            transfer_impl(world.runtime, world.auth, by=by, slug="votes", person="456"),
        ):
            with pytest.raises(ToolError, match="Only members can edit|editor first"):
                await refused
        page = await publish_impl(
            world.runtime, world.auth, by=by, slug="votes", access_mode="people", people=["<@456>"]
        )
    assert page.visible_outside_workspace
    assert next(
        p for p in (await list_impl(world.runtime, world.auth)).pages
    ).visible_outside_workspace


async def test_an_owner_or_editor_turned_outsider_has_no_page_tool_until_a_member_again(
    world: World,
) -> None:
    """The member's stored roles stay, but no tool acts on them while they are an outsider."""
    await put_page(world)
    async with world.factory.begin() as db:
        other = await make_account(db, tenant=world.tenant)
        await store.publish(
            db,
            tenant_id=world.tenant.id,
            agent_id="agent-bound",
            account_id=other.id,
            is_admin=False,
            slug="theirs",
            title="Theirs",
            html=HTML,
            change=PageChange(editors=(world.account.id,)),
            origin=None,
            new_link=False,
            now=datetime.now(UTC),
            limits=LIMITS,
        )
    await _hold_with_outsider(world)

    async def standing(*role_ids: str) -> None:
        async with world.factory.begin() as db:
            await upsert_member(
                db,
                tenant_id=world.tenant.id,
                platform_user_id="123",
                is_admin=False,
                now=datetime.now(UTC),
                role_ids=list(role_ids),
            )

    async with turn(world) as origin_id:
        by = await person_call(world.runtime, world.auth, origin_id)
        await standing("9002")
        for slug in ("votes", "theirs"):
            with pytest.raises(ToolError, match="Only members can use pages"):
                await publish_impl(world.runtime, world.auth, by=by, slug=slug, title="Out")
            with pytest.raises(ToolError, match="Only members can use pages"):
                await write_impl(
                    world.runtime,
                    world.auth,
                    slug=slug,
                    collection="votes",
                    doc_id="a",
                    data={"n": 1},
                    mode="set",
                )
        await standing(INTERNAL_ROLE)
        back = [
            await publish_impl(world.runtime, world.auth, by=by, slug=slug, title="Back")
            for slug in ("votes", "theirs")
        ]
    assert [p.title for p in back] == ["Back", "Back"], "the stored roles come back"


async def _admin_token(world: World, *scopes: str) -> AuthIdentity:
    """An operator token of an admin of the world's workspace."""
    async with world.factory.begin() as db:
        admin = await make_account(db, tenant=world.tenant)
        await make_platform_principal(
            db, platform="discord", external_id="900", tenant=world.tenant, account=admin
        )
    return auth_identity(
        admin.id,
        world.tenant.id,
        role=Role.ADMIN,
        token_kind="operator",
        scopes=frozenset(scopes),
        platform="discord",
    )


async def test_an_artifacts_data_token_lists_and_reads_and_writes_but_changes_no_page(
    world: World,
) -> None:
    """The scope opens the three data tools as the admin who minted it and no others."""
    await put_page(world)
    token = await _admin_token(world, "artifacts:data")
    written = await write_impl(
        world.runtime,
        token,
        slug="votes",
        collection="votes",
        doc_id="a",
        data={"choice": "yes"},
        mode="set",
    )
    assert written.revision == 1
    seen = await query_impl(
        world.runtime,
        token,
        slug="votes",
        collection="votes",
        order_by=None,
        descending=False,
        limit=None,
    )
    assert json.dumps({"choice": "yes"}) in seen
    assert [p.slug for p in (await list_impl(world.runtime, token)).pages] == ["votes"]
    nobody: PersonCall = None  # type: ignore[assignment]
    for refused in (
        publish_impl(world.runtime, token, by=nobody, slug="votes", title="x"),
        source_impl(world.runtime, token, by=nobody, slug="votes", version=None),
        delete_impl(world.runtime, token, by=nobody, slug="votes"),
        transfer_impl(world.runtime, token, by=nobody, slug="votes", person="456"),
        upload_url_impl(world.runtime, token, "a.html"),
    ):
        with pytest.raises(ToolError, match="operator token can only"):
            await refused


async def test_an_operator_token_without_artifacts_data_is_refused(world: World) -> None:
    await put_page(world)
    token = await _admin_token(world, "tenant:read")
    with pytest.raises(ToolError, match="does not have the artifacts:data scope"):
        await list_impl(world.runtime, token)


async def test_an_artifacts_data_token_meets_the_rules_its_admin_meets(world: World) -> None:
    """The token is its admin on the page: the collection rules that bind members leave a
    manager free, so they leave the token free too."""
    await put_page(world, collection_rules={"votes": CollectionRule(read="own", write="none")})
    token = await _admin_token(world, "artifacts:data")
    written = await write_impl(
        world.runtime,
        token,
        slug="votes",
        collection="votes",
        doc_id="a",
        data={"n": 1},
        mode="set",
    )
    assert written.revision == 1
    async with world.factory.begin() as db:
        member = await make_account(db, tenant=world.tenant)
        await make_platform_principal(
            db, platform="discord", external_id="457", tenant=world.tenant, account=member
        )
    theirs = auth_identity(
        member.id, world.tenant.id, role=Role.USER, platform="discord", platform_user_id="457"
    )
    with pytest.raises(ToolError, match="read-only"):
        await write_impl(
            world.runtime,
            theirs,
            slug="votes",
            collection="votes",
            doc_id="b",
            data={"n": 1},
            mode="set",
        )
