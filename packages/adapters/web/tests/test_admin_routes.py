"""`/api/admin/*` as the web app calls it: rights, shapes and an audit row per change."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import anthropic
import httpx
import pytest
from daimon.adapters.web import directory
from daimon.adapters.web.invites import issue_link
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.config import Settings, TurnSettings
from daimon.core.stores import (
    message_feedback,
    platform_names,
    security_audit,
    web_audit,
    web_invites,
)
from daimon.core.stores import web_identities as identities_store
from daimon.core.stores import web_people as people_store
from daimon.core.stores import web_roles as roles_store
from daimon.core.stores.domain import WebPersonRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.web_workspace_settings import save_settings
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.hang_limit import hang_limit
from daimon.testing.policy_races import BLOCKS_ANOTHER
from daimon.testing.turn_router import AGENT_ID, build_turn_router
from mux.testing.drivers.anthropic.ma_models import DEFAULT_AGENT_NAME
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .chat_support import (
    Workspace,
    build_turns,
    funded_workspace,
    shown_trail,
    signed_in,
    visitor_of,
)
from .conftest import PUBLIC_URL, FakeUpstream, WebClientFactory, web_settings

_OWN = {"X-Daimon-Web": "1", "Origin": PUBLIC_URL}
COOKIE = "__Host-daimon_web"
_ROUTES: list[tuple[str, str, dict[str, Any] | None]] = [
    ("GET", "/api/admin/people", None),
    ("GET", "/api/admin/groups", None),
    ("GET", "/api/admin/people/{member}", None),
    ("PATCH", "/api/admin/people/{member}", {"status": "suspended"}),
    ("POST", "/api/admin/people/{member}/link", None),
    ("DELETE", "/api/admin/people/{member}/link", None),
    ("GET", "/api/admin/invites", None),
    (
        "POST",
        "/api/admin/invites",
        {
            "email": "a@example.com",
            "role": "visitor",
            "agents": [AGENT_ID],
            "credit_usd": 5,
            "days": 7,
        },
    ),
    ("PATCH", f"/api/admin/invites/{uuid.uuid4()}", {"allow_files": True}),
    ("DELETE", f"/api/admin/invites/{uuid.uuid4()}", None),
    ("GET", "/api/admin/agent-access", None),
    ("PATCH", f"/api/admin/agent-access/{AGENT_ID}", {"web": False}),
    ("GET", "/api/admin/audit", None),
    ("GET", "/api/admin/feedback", None),
    ("GET", f"/api/admin/monitoring/agents/{AGENT_ID}", None),
    ("GET", f"/api/admin/monitoring/agents/{AGENT_ID}/conversations", None),
    ("GET", f"/api/admin/monitoring/agents/{AGENT_ID}/conversations/abc", None),
    ("GET", "/api/admin/overview", None),
    ("GET", "/api/admin/issues", None),
    ("GET", f"/api/admin/issues/{uuid.uuid4().hex}", None),
    ("GET", f"/api/admin/issues/{uuid.uuid4().hex}/events", None),
    ("POST", f"/api/admin/issues/{uuid.uuid4().hex}/state", {"action": "mute"}),
    ("GET", "/api/admin/settings", None),
    ("PATCH", "/api/admin/settings", {"default_agent": AGENT_ID}),
    ("PATCH", "/api/admin/settings", {"invokers": {"everyone": True}}),
    ("PATCH", "/api/admin/settings", {"selfhosted_models": "all"}),
    ("PATCH", f"/api/admin/agent-access/{AGENT_ID}", {"dm": {"who": "members"}}),
    ("GET", "/api/admin/dm", None),
    ("PATCH", "/api/admin/dm", {"default_agent": None}),
    ("POST", "/api/admin/dm/rules", {"subject": "everyone"}),
    ("PATCH", "/api/admin/dm/rules/0", {"locked": False}),
    ("DELETE", "/api/admin/dm/rules/0", None),
    ("GET", "/api/admin/dm/explain?user=u-1", None),
    ("GET", "/api/admin/dm/people?q=a", None),
    ("GET", "/api/admin/platform-groups", None),
]


_SETTINGS = Settings(
    _env_file=None,  # pyright: ignore[reportCallIssue]
    database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
    turn=TurnSettings(channel_backends=True),
)


@dataclass
class Admin:
    client: httpx.AsyncClient
    ws: Workspace
    member: WebPersonRow
    member_token: str

    def as_member(self) -> None:
        self.client.cookies.set(COOKIE, self.member_token, domain="web.example.com")

    async def save_setting(self, **change: object) -> httpx.Response:
        """Save on the revision read just now, as the settings page does."""
        url = "/api/admin/settings"
        revision = (await self.client.get(url)).json()["revision"]
        return await self.client.patch(url, json={"revision": revision, **change})

    async def trail(
        self, factory: async_sessionmaker[AsyncSession]
    ) -> list[tuple[str, str, str | None]]:
        return await shown_trail(factory, self.ws.tenant_id)


async def _member(
    factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, name: str = "Mia"
) -> WebPersonRow:
    person_id = uuid.uuid4()
    async with factory.begin() as db:
        principal = await get_or_create_platform_principal(
            db, tenant_id=tenant_id, platform="web", external_id=str(person_id)
        )
        return await people_store.upsert_member(
            db,
            tenant_id=tenant_id,
            account_id=principal.account_id,
            display_name=name,
            workspace_name="Acme",
            email=f"{name.lower()}@example.com",
            new_person_id=person_id,
        )


@asynccontextmanager
async def signed_in_admin(
    web_client: WebClientFactory,
    factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    *,
    settings: Settings = _SETTINGS,
    provider: FakeUpstream | None = None,
) -> AsyncIterator[Admin]:
    """Ada, the owner, signed in; Mia, a member, ready to sign in."""
    ws = await funded_workspace(factory)
    member = await _member(factory, ws.tenant_id)
    async with factory.begin() as db:
        await roles_store.set_workspace_role(
            db,
            tenant_id=ws.tenant_id,
            account_id=ws.person.account_id,
            role="owner",
            granted_by_account_id=None,
        )
    owner_token = await signed_in(factory, ws.person)
    member_token = await signed_in(factory, member)
    turns = build_turns(factory, build_turn_router(str(ws.tenant_id)), tmp_path)
    async with web_client(
        web_settings(), sessionmaker=factory, turns=turns, settings=settings, provider=provider
    ) as client:
        client.headers.update(_OWN)
        client.cookies.set(COOKIE, owner_token, domain="web.example.com")
        yield Admin(client, ws, member, member_token)


async def test_members_are_refused_every_admin_route(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        admin.as_member()
        refused = {
            path: (
                await admin.client.request(method, path.format(member=admin.member.id), json=body)
            ).status_code
            for method, path, body in _ROUTES
        }

    assert set(refused.values()) == {403}, f"every admin route refuses a member: {refused}"
    assert await admin.trail(db_session_factory) == [], "a refused change leaves no audit row"


async def test_people_are_listed_and_role_and_status_changes_are_audited(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        listed = (await admin.client.get("/api/admin/people")).json()
        url = f"/api/admin/people/{admin.member.id}"
        promoted = await admin.client.patch(url, json={"role": "admin"})
        suspended = await admin.client.patch(url, json={"status": "suspended"})
        restored = await admin.client.patch(url, json={"status": "active"})
        demoted = await admin.client.patch(url, json={"role": "member"})
        myself = await admin.client.patch(
            f"/api/admin/people/{admin.ws.person.id}", json={"status": "suspended"}
        )
        sole_owner = await admin.client.patch(
            f"/api/admin/people/{admin.ws.person.id}", json={"role": "admin"}
        )

    mia = next(p for p in listed if p["id"] == str(admin.member.id))
    assert set(mia) == {
        "id",
        "name",
        "email",
        "role",
        "status",
        "groups",
        "identities",
        "credit",
        "last_seen",
    }, "a person has the shape the app reads"
    assert (mia["name"], mia["role"], mia["status"]) == ("Mia", "member", "active")
    assert promoted.json()["role"] == "admin", promoted.text
    assert suspended.json()["status"] == "suspended" and restored.json()["status"] == "active"
    assert demoted.json()["role"] == "member", demoted.text
    assert myself.status_code == 409, "an admin cannot suspend themselves"
    assert sole_owner.status_code == 409, "the last owner cannot step down"
    assert await admin.trail(db_session_factory) == [
        ("Changed role", "Mia", "Member to Admin"),
        ("Suspended", "Mia", None),
        ("Restored", "Mia", None),
        ("Changed role", "Mia", "Admin to Member"),
    ], "each change is audited once, and refused ones not at all"


async def test_groups_and_people_fill_the_pickers(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            await identities_store.link_identity(
                db,
                tenant_id=admin.ws.tenant_id,
                person_id=admin.member.id,
                provider="discord",
                issuer="",
                subject="mia",
                label="mia",
                groups=["Leadership"],
            )
        groups = (await admin.client.get("/api/admin/groups")).json()
        found = (await admin.client.get("/api/admin/people", params={"q": "MIA"})).json()
        none = (await admin.client.get("/api/admin/people", params={"q": "nobody"})).json()

    assert groups == [
        {"id": "everyone", "name": "Everyone", "members": 2},
        {"id": "Leadership", "name": "Leadership", "members": 1},
    ], "the built-in group first, then each group people carry, with head counts"
    assert [p["id"] for p in found] == [str(admin.member.id)], "a name part finds the person"
    assert none == [], "no match is an empty list"


async def test_a_suspended_owner_does_not_count_as_the_workspace_owner(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        url = f"/api/admin/people/{admin.member.id}"
        await admin.client.patch(url, json={"role": "owner"})
        await admin.client.patch(url, json={"status": "suspended"})
        step_down = await admin.client.patch(
            f"/api/admin/people/{admin.ws.person.id}", json={"role": "admin"}
        )
        await admin.client.patch(url, json={"status": "active"})
        step_down_again = await admin.client.patch(
            f"/api/admin/people/{admin.ws.person.id}", json={"role": "admin"}
        )

    assert step_down.status_code == 409, "the only active owner cannot step down"
    assert step_down_again.status_code == 200, "with another active owner they can"


@pytest.mark.parametrize(
    "case",
    ["suspend", "restore", "revoke-admin", "revoke-owner", "promote", "foreign"],
)
async def test_people_manage_the_grant_after_chat_membership_changes(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    case: str,
) -> None:
    from daimon.core.stores import workspace_members
    from daimon.core.stores.identity import create_platform_principal, mark_principal_foreign

    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        tenant_id = admin.ws.tenant_id
        target = admin.member
        url = f"/api/admin/people/{target.id}"
        held = "admin" if case == "revoke-admin" else "owner"
        if case != "promote":
            granted = await admin.client.patch(url, json={"role": held})
            assert granted.status_code == 200, granted.text
        if case == "restore":
            suspended = await admin.client.patch(url, json={"status": "suspended"})
            assert suspended.status_code == 200, suspended.text

        async with db_session_factory.begin() as db:
            principal = await create_platform_principal(
                db,
                tenant_id=tenant_id,
                account_id=target.account_id,
                platform="discord",
                external_id="u-linked",
            )
            await workspace_members.replace_members(
                db,
                tenant_id=tenant_id,
                members={"u-linked": case == "foreign"},
                workspace_name="Acme",
                now=datetime.now(UTC),
            )
            if case == "foreign":
                await mark_principal_foreign(db, principal_id=principal.id, home_id="elsewhere")
            else:
                await workspace_members.delete_member(
                    db, tenant_id=tenant_id, platform_user_id="u-linked", now=datetime.now(UTC)
                )
            if case in {"suspend", "restore"}:
                await roles_store.set_workspace_role(
                    db,
                    tenant_id=tenant_id,
                    account_id=admin.ws.person.account_id,
                    role="admin",
                    granted_by_account_id=None,
                )

        if case in {"suspend", "restore"}:
            status = "suspended" if case == "suspend" else "active"
            refused = await admin.client.patch(url, json={"status": status})
            assert refused.status_code == 403, refused.text
            unchanged = (await admin.client.get(url)).json()
            assert unchanged["role"] == "owner"
            assert unchanged["status"] == ("active" if case == "suspend" else "suspended")
            return

        if case == "promote":
            changed = await admin.client.patch(url, json={"role": "admin"})
            assert changed.status_code == 200, changed.text
            assert changed.json()["role"] == "admin"
            return

        if case == "foreign":
            admin.as_member()
            refused = await admin.client.get("/api/admin/settings")
            assert refused.status_code == 403, refused.text
            token = await signed_in(db_session_factory, admin.ws.person)
            admin.client.cookies.set(COOKIE, token, domain="web.example.com")

        listed = (await admin.client.get("/api/admin/people")).json()
        assert next(p["role"] for p in listed if p["id"] == str(target.id)) == held
        assert (await admin.client.get(url)).json()["role"] == held
        changed = await admin.client.patch(url, json={"role": "member"})
        assert changed.status_code == 200, changed.text
        assert changed.json()["role"] == "member"
        async with db_session_factory.begin() as db:
            assert (
                await roles_store.get_workspace_role(
                    db, tenant_id=tenant_id, account_id=target.account_id
                )
                is None
            )
            await workspace_members.upsert_member(
                db,
                tenant_id=tenant_id,
                platform_user_id="u-linked",
                is_admin=False,
                now=datetime.now(UTC),
            )
        assert (await admin.client.get(url)).json()["role"] == "member"
        admin.as_member()
        assert (await admin.client.get("/api/me")).json()["role"] == "member"
        assert (await admin.client.get("/api/admin/settings")).status_code == 403


async def test_invites_are_created_listed_and_revoked(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    body = {
        "email": "guest@example.com",
        "role": "visitor",
        "agents": [AGENT_ID],
        "credit_usd": 10,
        "days": 7,
    }
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        made = await admin.client.post("/api/admin/invites", json=body)
        no_agent = await admin.client.post("/api/admin/invites", json={**body, "agents": []})
        listed = (await admin.client.get("/api/admin/invites")).json()
        revoked = await admin.client.delete(f"/api/admin/invites/{made.json()['id']}")
        after = (await admin.client.get("/api/admin/invites")).json()
        preview = await admin.client.get(f"/api/invites/{made.json()['link'].rsplit('/', 1)[1]}")

    invite = made.json()
    assert invite["link"].startswith(f"{PUBLIC_URL}/invite/"), "the link is shown once, on create"
    assert (invite["status"], invite["by"], invite["credit_usd"]) == ("pending", "Ada", 10.0)
    assert [a["name"] for a in invite["agents"]] == [DEFAULT_AGENT_NAME]
    assert no_agent.status_code == 422, "a visitor invite needs an agent"
    assert [i["id"] for i in listed] == [invite["id"]] and "link" not in listed[0], (
        "the list never shows a link again"
    )
    assert revoked.json() == {"ok": True} and after == [], "a revoked invite is gone"
    assert preview.status_code == 404, "and its link no longer opens"
    assert await admin.trail(db_session_factory) == [
        ("Created invite", "guest@example.com", f"Visitor, {DEFAULT_AGENT_NAME}, $10.00"),
        ("Revoked invite", "guest@example.com", None),
    ]


async def test_files_are_off_for_a_new_visitor_invite_and_a_member_invite_stores_none(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    visitor = {
        "email": "guest@example.com",
        "role": "visitor",
        "agents": [AGENT_ID],
        "credit_usd": 5,
        "days": 7,
    }
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        plain = (await admin.client.post("/api/admin/invites", json=visitor)).json()
        allowed = (
            await admin.client.post("/api/admin/invites", json={**visitor, "allow_files": True})
        ).json()
        member = (
            await admin.client.post(
                "/api/admin/invites",
                json={**visitor, "role": "member", "agents": [], "allow_files": True},
            )
        ).json()

    assert plain["allow_files"] is False, "files are off unless the admin turns them on"
    assert allowed["allow_files"] is True
    assert member["allow_files"] is False, "a member needs no setting, so none is stored"


async def test_an_admin_turns_files_on_and_off_for_a_visitor_invite_with_an_audit_row(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        made = (
            await admin.client.post(
                "/api/admin/invites",
                json={
                    "email": "guest@example.com",
                    "role": "visitor",
                    "agents": [AGENT_ID],
                    "credit_usd": 5,
                    "days": 7,
                },
            )
        ).json()
        url = f"/api/admin/invites/{made['id']}"
        on = await admin.client.patch(url, json={"allow_files": True})
        again = await admin.client.patch(url, json={"allow_files": True})
        off = await admin.client.patch(url, json={"allow_files": False})
        listed = (await admin.client.get("/api/admin/invites")).json()

    assert on.json()["allow_files"] is True and off.json()["allow_files"] is False
    assert again.status_code == 200, "setting what is already set is fine"
    assert [i["allow_files"] for i in listed] == [False], "the list shows the setting"
    assert (await admin.trail(db_session_factory))[1:] == [
        ("Turned files on", "guest@example.com", None),
        ("Turned files off", "guest@example.com", None),
    ], "one audit row per change, none for a repeat"


async def test_files_cannot_be_set_on_a_member_invite_or_an_invite_of_another_workspace(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    other = await funded_workspace(db_session_factory)
    async with db_session_factory.begin() as db:
        theirs, _ = await issue_link(
            db,
            tenant_id=other.tenant_id,
            kind="invite",
            expires_at=datetime.now(UTC) + timedelta(days=7),
            created_by_account_id=other.person.account_id,
        )
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        member = (
            await admin.client.post(
                "/api/admin/invites",
                json={"email": "m@example.com", "role": "member", "credit_usd": 0, "days": 7},
            )
        ).json()
        for invite_id in (member["id"], str(theirs.id)):
            res = await admin.client.patch(
                f"/api/admin/invites/{invite_id}", json={"allow_files": True}
            )
            assert res.status_code == 404, f"{invite_id} is not this workspace's visitor invite"

    async with db_session_factory() as db:
        kept = await web_invites.get_invite(db, tenant_id=other.tenant_id, invite_id=theirs.id)
    assert kept is not None and not kept.allow_files, "the other workspace's invite is untouched"
    assert await admin.trail(db_session_factory) == [
        ("Created invite", "m@example.com", "Member, $0.00")
    ], "a refused change leaves no audit row"


async def test_a_visitor_person_shows_their_invites_files_setting_to_admins(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        guest = await visitor_of(db_session_factory, admin.ws, allow_files=True)
        shown = (await admin.client.get(f"/api/admin/people/{guest.id}")).json()
        member = (await admin.client.get(f"/api/admin/people/{admin.member.id}")).json()

    assert (shown["invite_id"] is not None, shown["allow_files"]) == (True, True)
    assert (member["invite_id"], member["allow_files"]) == (None, None), (
        "a member has no setting to show"
    )


async def test_turning_web_chat_off_hides_the_agent_from_members(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        [before] = (await admin.client.get("/api/admin/agent-access")).json()
        changed = await admin.client.patch(
            f"/api/admin/agent-access/{AGENT_ID}", json={"web": False}
        )
        admin.as_member()
        agents = (await admin.client.get("/api/chat/agents")).json()

    assert before == {
        "agent": before["agent"],
        "web": True,
        "who": "everyone",
        "groups": [],
        "fixed_to": None,
        "fixed_name": None,
        "dm": {"on": True, "who": "members", "users": [], "groups": []},
    }, "an agent nobody configured is on for everyone"
    assert changed.json()["web"] is False, changed.text
    assert agents == [], "a member no longer sees it"
    assert await admin.trail(db_session_factory) == [
        ("Turned off web chat", DEFAULT_AGENT_NAME, None)
    ]


async def test_an_agent_kept_to_a_channel_cannot_be_opened_on_the_web(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            await seed_access_policy(
                db,
                tenant_id=admin.ws.tenant_id,
                policy=TenantAccessPolicy(
                    agent_rules={DEFAULT_AGENT_NAME: AgentRule(runs_in=("c-1",))}
                ),
            )
        [unnamed] = (await admin.client.get("/api/admin/agent-access")).json()
        async with db_session_factory.begin() as db:
            await platform_names.upsert_channel_names(
                db, tenant_id=admin.ws.tenant_id, platform="discord", names={"c-1": "support"}
            )
        [row] = (await admin.client.get("/api/admin/agent-access")).json()
        changed = await admin.client.patch(
            f"/api/admin/agent-access/{AGENT_ID}", json={"web": True}
        )

    assert (row["web"], row["fixed_to"]) == (False, "c-1"), "it shows where it is kept"
    assert unnamed["fixed_name"] == "Unnamed channel", "a channel nobody named says so"
    assert row["fixed_name"] == "support", "and a named one shows its name"
    assert changed.status_code == 403, "and its web switch cannot be turned on"
    assert await admin.trail(db_session_factory) == []


async def test_settings_are_read_without_switches_that_are_features(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Web modules, direct messages, read-only DM memory and typed mentions are set on the
    feature list only; the settings page neither lists nor accepts them."""
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        before = (await admin.client.get("/api/admin/settings")).json()
        refused = [
            await admin.client.patch("/api/admin/settings", json=body)
            for body in (
                {"modules": {"agents": False}},
                {"dm_enabled": True},
                {"dm_memory_read_only": True},
                {"plain_text_mentions": True},
                {"providers": ["anthropic"]},
            )
        ]
        features = (await admin.client.get("/api/features")).json()["features"]

    assert set(before) == {"revision", "default_agent", "access", "selfhosted_models"}, before
    assert set(before["access"]) == {"people", "others"}, before["access"]
    assert before["default_agent"] == AGENT_ID, "the workspace default is offered"
    assert [r.status_code for r in refused] == [422] * 5, "a removed field is refused, not ignored"
    assert await admin.trail(db_session_factory) == [], "a stale switch changes nothing"
    shown = {f["key"] for f in features}
    assert {"web.agents", "dm_memory_read_only"} <= shown, "the feature list holds the switches"


async def test_a_web_module_is_turned_off_on_the_feature_list(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        changed = await admin.client.put(
            "/api/features", json={"key": "web.agents", "tier": "workspace", "value": "off"}
        )
        admin.as_member()
        me = (await admin.client.get("/api/me")).json()

    assert changed.status_code == 200, changed.text
    assert "agents" not in me["modules"], "a module turned off is gone for the workspace"


async def test_access_settings_start_open_and_name_what_the_workspace_has(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        got = (await admin.client.get("/api/admin/settings")).json()

    assert got["access"] == {"people": None, "others": 0}
    assert got["selfhosted_models"] is None, "no self-hosted models, no list to choose from"


async def test_who_can_use_the_agents_changes_with_an_audit_row_each(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        limited = await admin.save_setting(invokers={"people": [str(admin.member.id)]})
        opened = await admin.save_setting(invokers={"everyone": True})

    assert limited.json()["access"]["people"] == [{"id": str(admin.member.id), "name": "Mia"}]
    assert opened.json()["access"] == {"people": None, "others": 0}
    assert await admin.trail(db_session_factory) == [
        ("Changed setting", "Who can use the agents", "1 people"),
        ("Changed setting", "Who can use the agents", "Everyone"),
    ]


async def test_a_bad_access_change_is_refused_whole(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        nobody = await admin.save_setting(invokers={"people": []})
        stranger = await admin.save_setting(invokers={"people": [str(uuid.uuid4())]})
        after = (await admin.client.get("/api/admin/settings")).json()

    assert (nobody.status_code, stranger.status_code) == (422, 422)
    assert "at least one" in nobody.json()["detail"]
    assert after["access"]["people"] is None, "nothing in a refused change is kept"
    assert await admin.trail(db_session_factory) == []


async def test_of_two_readers_who_save_the_second_is_refused_and_the_first_stands(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        url = "/api/admin/settings"
        await _seed_selfhosted(db_session_factory, admin.ws.tenant_id, "gw/a", "gw/b")
        one, two = [(await admin.client.get(url)).json()["revision"] for _ in range(2)]
        mia = {"invokers": {"people": [str(admin.member.id)]}}
        people = await admin.client.patch(url, json={"revision": one, **mia})
        three = people.json()["revision"]
        models = await admin.client.patch(
            url, json={"revision": three, "selfhosted_models": ["gw/a"]}
        )
        refused = [
            await admin.client.patch(url, json=body)
            for body in (
                {"revision": two, "invokers": {"everyone": True}},
                {"revision": two, "default_agent": AGENT_ID},
                {"revision": three, "selfhosted_models": ["gw/b"]},
                {"invokers": {"everyone": True}},  # a page from before revisions
            )
        ]
        after = (await admin.client.get(url)).json()

    assert (people.status_code, models.status_code) == (200, 200), models.text
    busy = (409, {"detail": "Settings are being changed. Try again."})
    assert [(r.status_code, r.json()) for r in refused] == [busy] * 4
    assert after == models.json(), "nothing of a refused save is stored"
    assert after["access"] == {"people": [{"id": str(admin.member.id), "name": "Mia"}], "others": 0}
    assert after["selfhosted_models"]["allowed"] == ["gw/a"]


async def test_a_save_of_who_may_use_the_agents_keeps_a_default_agent_chosen_meanwhile(
    web_client: WebClientFactory,
    db_clean: None,
    db_committing_engine: AsyncEngine,
    tmp_path: Path,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with signed_in_admin(web_client, sessions, tmp_path) as admin:
        tenant_id, now = admin.ws.tenant_id, datetime(2026, 1, 1, tzinfo=UTC)
        async with sessions.begin() as db:
            await save_settings(db, tenant_id=tenant_id, default_agent="ag_old", now=now)
        async with sessions() as other:
            await save_settings(other, tenant_id=tenant_id, default_agent="ag_new", now=now)
            saving = asyncio.ensure_future(
                admin.save_setting(invokers={"people": [str(admin.member.id)]})
            )
            async with hang_limit("the save to end or to wait for the other admin"):
                while not (saving.done() or await other.scalar(BLOCKS_ANOTHER)):
                    await asyncio.sleep(0)
            await other.commit()
        saved = await saving
        after = (await admin.client.get("/api/admin/settings")).json()

    assert saved.status_code == 200, saved.text
    assert after["default_agent"] == "ag_new"
    assert after["access"]["people"] == [{"id": str(admin.member.id), "name": "Mia"}]


async def test_a_save_changes_one_setting(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The models are saved after the rest, so two at once could leave half of a refused save."""
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        both = await admin.save_setting(invokers={"everyone": True}, selfhosted_models="all")

    assert both.status_code == 422
    assert await admin.trail(db_session_factory) == []


async def _seed_selfhosted(
    db_session_factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, *models: str
) -> None:
    from datetime import UTC, datetime

    from daimon.core._models import SelfHostedEnvironmentRecord
    from daimon.core.selfhosted_models import catalog_row
    from daimon.core.stores import selfhosted_catalog
    from daimon.core.stores.domain import SelfHostedSetupRow
    from mux.drivers.selfhosted.wire import ModelEntry

    now = datetime.now(UTC)
    async with db_session_factory.begin() as db:
        db.add(
            SelfHostedEnvironmentRecord(
                id="sh_env_w", tenant_id=tenant_id, name="default", spec={"name": "default"}
            )
        )
        setup = SelfHostedSetupRow(
            tenant_id=tenant_id,
            environment_id="sh_env_w",
            agent_id="sh_agent_w",
            harness_origin="https://harness.example",
            auth_ref="TOKEN",
            default_model=models[0],
        )
        await selfhosted_catalog.upsert_setup(db, setup)
        entries = [
            ModelEntry.model_validate(
                {
                    "id": m,
                    "provider": m.split("/")[0],
                    "name": m,
                    "supports": ["tools"],
                    "price": {"source": "free", "as_of": "2026-01-01T00:00:00Z"},
                }
            )
            for m in models
        ]
        await selfhosted_catalog.replace_models(
            db,
            setup,
            [
                catalog_row(e, tenant_id=tenant_id, environment_id="sh_env_w", now=now)
                for e in entries
            ],
        )


async def test_an_admin_chooses_the_selfhosted_models_the_workspace_offers(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        await _seed_selfhosted(db_session_factory, admin.ws.tenant_id, "gw/a", "gw/b", "loc/c")
        shown = (await admin.client.get("/api/admin/settings")).json()["selfhosted_models"]
        empty = await admin.save_setting(selfhosted_models=[])
        bad = await admin.save_setting(selfhosted_models=["Bad Id"])
        chosen = await admin.save_setting(selfhosted_models=["gw/a", "loc/c"])
        pattern = await admin.save_setting(selfhosted_models=["gw/*", "loc/c"])
        all_ = await admin.save_setting(selfhosted_models="all")

    assert [(m["id"], m["group"]) for m in shown["models"]] == [
        ("gw/a", "gw"),
        ("gw/b", "gw"),
        ("loc/c", "loc"),
    ]
    assert shown["allowed"] is None, "no list offers every model"
    assert (empty.status_code, bad.status_code) == (422, 422)
    assert chosen.json()["selfhosted_models"]["allowed"] == ["gw/a", "loc/c"]
    assert pattern.json()["selfhosted_models"]["allowed"] == ["gw/*", "loc/c"], (
        "the admin's patterns come back as saved, not as the ids they match today"
    )
    assert all_.json()["selfhosted_models"]["allowed"] is None
    assert [t for t in await admin.trail(db_session_factory) if t[1] == "Self-hosted models"] == [
        ("Changed setting", "Self-hosted models", "2 models"),
        ("Changed setting", "Self-hosted models", "2 models"),
        ("Changed setting", "Self-hosted models", "All models"),
    ]


async def test_the_audit_log_names_who_acted(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        await admin.client.patch(
            f"/api/admin/people/{admin.member.id}", json={"status": "suspended"}
        )
        [entry] = (await admin.client.get("/api/admin/audit")).json()

    assert (entry["who"], entry["action"]) == ("Ada", "Suspended")
    assert entry["target"] == {"kind": "person", "id": str(admin.member.id), "name": "Mia"}
    assert entry["actor_id"] == str(admin.ws.person.id), "the actor links to their person"
    assert entry["source"] == "web"
    assert set(entry) == {"id", "source", "at", "who", "actor_id", "action", "target"}, (
        "no detail, no key"
    )


async def test_the_audit_log_shows_an_erased_person_by_a_generic_label(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        url = f"/api/admin/people/{admin.member.id}"
        await admin.client.patch(url, json={"status": "suspended"})
        await admin.client.post(
            "/api/admin/invites",
            json={"email": "guest@example.com", "role": "member", "credit_usd": 0, "days": 7},
        )
        before = (await admin.client.get("/api/admin/audit")).json()
        async with db_session_factory.begin() as db:
            await people_store.delete_for_account(db, account_id=admin.member.account_id)
        after = (await admin.client.get("/api/admin/audit")).json()

    assert {e["action"]: e["target"]["name"] for e in before} == {
        "Suspended": "Mia",
        "Created invite": "guest@example.com",
    }, "while they exist, a person and an invite are shown by name and address"
    assert {e["action"]: e["target"]["name"] for e in after} == {
        "Suspended": "A person",
        "Created invite": "guest@example.com",
    }, "an erased person is a generic label; an invite nobody accepted is still its own"
    async with db_session_factory() as db:
        rows = await web_audit.list_recent(db, tenant_id=admin.ws.tenant_id)
    assert "Mia" not in " ".join(f"{r.target} {r.detail}" for r in rows), (
        "the stored text never held the name"
    )


async def _statements(engine: AsyncEngine, client: httpx.AsyncClient, path: str) -> int:
    """How many SQL statements one GET of `path` runs."""
    seen: list[str] = []

    def capture(_conn: object, _cursor: object, statement: str, *_rest: object) -> None:
        seen.append(statement)

    event.listen(engine.sync_engine, "before_cursor_execute", capture)
    try:
        response = await client.get(path)
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", capture)
    assert response.status_code == 200, response.text
    return len(seen)


async def test_the_people_list_runs_the_same_queries_however_many_people_there_are(
    web_client: WebClientFactory,
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        few = await _statements(db_engine, admin.client, "/api/admin/people")
        for name in ("Ben", "Cy", "Di", "Ed", "Flo"):
            await _member(db_session_factory, admin.ws.tenant_id, name)
        many = await _statements(db_engine, admin.client, "/api/admin/people")
        listed = (await admin.client.get("/api/admin/people")).json()

    assert len(listed) == 7, "everyone is listed"
    assert many == few, f"the list batches its loads: {few} statements for 2 people, {many} for 7"
    assert {p["credit"] for p in listed} == {None}, "a list leaves out each person's credit"


async def test_lists_page_with_a_cursor_and_stay_plain_arrays(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        for name in ("Ben", "Cy", "Di"):
            await _member(db_session_factory, admin.ws.tenant_id, name)
        for n in range(3):
            await admin.client.post(
                "/api/admin/invites",
                json={"email": f"g{n}@example.com", "role": "member", "credit_usd": 0, "days": 7},
            )
        seen: dict[str, list[str]] = {}
        for path, key in (("/api/admin/people", "id"), ("/api/admin/invites", "id")):
            ids: list[str] = []
            cursor: str | None = None
            while True:
                params: dict[str, Any] = {"limit": 2}
                if cursor:
                    params["cursor"] = cursor
                page = await admin.client.get(path, params=params)
                assert page.status_code == 200, page.text
                assert len(page.json()) <= 2, "a page holds at most `limit` rows"
                ids += [row[key] for row in page.json()]
                cursor = page.headers.get("X-Next-Cursor")
                if cursor is None:
                    break
            seen[path] = ids
        everyone = [p["id"] for p in (await admin.client.get("/api/admin/people")).json()]
        bad = await admin.client.get("/api/admin/people", params={"cursor": "nope"})
        huge = await admin.client.get("/api/admin/people", params={"limit": 100000})

    assert seen["/api/admin/people"] == everyone, "paging visits every person once, in order"
    assert len(seen["/api/admin/people"]) == 5, "the owner, Mia and three more"
    assert len(set(seen["/api/admin/invites"])) == len(seen["/api/admin/invites"]) == 3, (
        "paging visits every invite once"
    )
    assert bad.status_code == 422, "a made-up cursor is refused"
    assert huge.status_code == 422, "a limit past the cap is refused"


async def test_the_audit_log_pages_newest_first(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        url = f"/api/admin/people/{admin.member.id}"
        for status in ("suspended", "active", "suspended"):
            await admin.client.patch(url, json={"status": status})
        first = await admin.client.get("/api/admin/audit", params={"limit": 2})
        second = await admin.client.get(
            "/api/admin/audit",
            params={"limit": 2, "cursor": first.headers["X-Next-Cursor"]},
        )

    assert [e["action"] for e in first.json()] == ["Suspended", "Restored"], "newest first"
    assert [e["action"] for e in second.json()] == ["Suspended"], "the rest follow"
    assert "X-Next-Cursor" not in second.headers, "the last page names no next one"


async def _event(
    admin: Admin,
    factory: async_sessionmaker[AsyncSession],
    *,
    tool: str,
    at: datetime,
    account: uuid.UUID | None,
    agent_name: str | None = None,
) -> None:
    async with factory.begin() as db:
        await security_audit.append_event(
            db,
            tenant_id=admin.ws.tenant_id,
            account_id=account,
            agent_id=None,
            agent_name=agent_name,
            platform="discord",
            platform_user_id="1100000000000000001",
            tool_name=tool,
            operation="clear_pin",
            outcome="denied",
            reason="needs_admin",
            token_kind="operator",
            target_channel_id="1200000000000000009",
            content_hmac="secret-hash",
            occurred_at=at,
        )


async def test_the_audit_log_adds_chat_tool_calls_and_panel_writes_with_stored_fields_only(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        await admin.client.patch(
            f"/api/admin/people/{admin.member.id}", json={"status": "suspended"}
        )
        at = datetime.now(UTC) + timedelta(minutes=1)
        await _event(
            admin,
            db_session_factory,
            tool="channel_backend",
            at=at,
            account=admin.member.account_id,
        )
        entries = (await admin.client.get("/api/admin/audit")).json()
        only = (await admin.client.get("/api/admin/audit", params={"source": "security"})).json()

    assert [e["source"] for e in entries] == ["security", "web"]
    [event] = only
    assert (event["who"], event["action"], event["detail"]) == (
        "Mia",
        "Channel backend: clear pin",
        "Refused",
    )
    assert dict(event["facts"]) == {
        "Where": "Chat tool",
        "Tool": "Channel backend",
        "Operation": "Clear pin",
        "Outcome": "Refused",
        "Reason": "needs_admin",
        "Platform": "discord",
        "Token": "operator",
    }, "only stored, readable fields; no hash, no chat user id"
    assert event["channel"] == {"id": "1200000000000000009", "name": None}, "by name once known"
    assert event["reference"] is None, "no message or turn stored"
    assert "secret-hash" not in str(entries)


async def test_the_audit_log_filters_by_source_actor_kind_and_date(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        await admin.client.patch(
            f"/api/admin/people/{admin.member.id}", json={"status": "suspended"}
        )
        old = datetime(2026, 1, 5, 9, tzinfo=UTC)
        await _event(
            admin,
            db_session_factory,
            tool="panel:agent_backend",
            at=old,
            account=admin.member.account_id,
        )
        await _event(
            admin,
            db_session_factory,
            tool="channel_backend",
            at=old,
            account=None,
            agent_name="Helper",
        )

        async def get(**params: str) -> list[dict[str, Any]]:
            return (await admin.client.get("/api/admin/audit", params=params)).json()

        by_actor = await get(actor=str(admin.ws.person.id))
        by_member = await get(actor=str(admin.member.id))
        by_kind = await get(kind="panel:agent_backend")
        by_day = await get(**{"from": "2026-01-05", "to": "2026-01-05"})
        after = await get(**{"from": "2026-01-06"})
        stranger = await get(actor=str(uuid.uuid4()))
        kinds = (await admin.client.get("/api/admin/audit/kinds")).json()
        bad_day = await admin.client.get("/api/admin/audit", params={"from": "soon"})
        bad_source = await admin.client.get("/api/admin/audit", params={"source": "nope"})

    assert [e["action"] for e in by_actor] == ["Suspended"]
    assert [e["action"] for e in by_member] == ["Panel: agent backend"]
    assert stranger == [], "a person who is not in this workspace has no rows"
    assert [e["action"] for e in by_kind] == ["Panel: agent backend"]
    assert sorted(e["who"] for e in by_day) == ["Helper", "Mia"]
    assert [e["action"] for e in after] == ["Suspended"]
    assert kinds == [
        {"source": "web", "value": "Suspended", "label": "Suspended"},
        {"source": "security", "value": "channel_backend", "label": "Channel backend"},
        {"source": "security", "value": "panel:agent_backend", "label": "Panel: agent backend"},
    ]
    assert (bad_day.status_code, bad_source.status_code) == (422, 422)


async def test_the_audit_log_and_its_kinds_stay_admin_only(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        admin.as_member()
        refused = [
            (await admin.client.get(path)).status_code
            for path in ("/api/admin/audit", "/api/admin/audit/kinds")
        ]

    assert refused == [403, 403]


async def test_an_id_in_the_path_that_is_no_uuid_is_not_found(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        refused = {
            (method, path): (await admin.client.request(method, path, json=body)).status_code
            for method, path, body in (
                ("GET", "/api/admin/people/nope", None),
                ("PATCH", "/api/admin/people/nope", {"status": "active"}),
                ("DELETE", "/api/admin/invites/nope", None),
                ("DELETE", "/api/credits/allowances/nope", None),
                ("GET", "/api/chat/sessions/nope", None),
            )
        }
        bad_body = await admin.client.patch(
            f"/api/admin/people/{admin.member.id}", json={"status": "gone"}
        )

    assert set(refused.values()) == {404}, f"a made-up id reads as an unknown one: {refused}"
    assert bad_body.status_code == 422, "other validation failures keep their 422"


async def test_an_unreachable_model_provider_is_a_503_not_a_500(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def down(*_: object, **__: object) -> list[Any]:
        raise anthropic.APIConnectionError(request=httpx.Request("GET", "https://api.example.com"))

    monkeypatch.setattr(directory, "list_agents_by_tenant", down)
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        got = {
            path: await admin.client.get(path)
            for path in ("/api/admin/agent-access", "/api/admin/settings", "/api/admin/audit")
        }

    assert got["/api/admin/agent-access"].status_code == 503, "agent access needs the provider"
    assert got["/api/admin/agent-access"].json() == {
        "detail": "The model provider is unreachable. Try again soon."
    }, "a short refusal the page can show"
    assert got["/api/admin/settings"].status_code == 503, "so does the settings list of agents"
    assert got["/api/admin/audit"].status_code == 200, "the log reads no agents"


async def test_feedback_counts_by_agent_and_shows_no_text_or_voter(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            result = await message_feedback.record_vote(
                db,
                tenant_id=admin.ws.tenant_id,
                platform="discord",
                message_id="m1",
                channel_id="c",
                platform_user_id="voter-secret",
                account_id=None,
                ma_session_id="s-unknown",
                vote="down",
            )
            await message_feedback.attach_feedback_details(
                db,
                feedback_id=result.row.id,
                platform_user_id="voter-secret",
                feedback_text="private words",
                feedback_reasons=["too_slow"],
            )
        res = await admin.client.get("/api/admin/feedback?days=7")

    assert res.status_code == 200, res.text
    body = res.json()
    assert body["days"] == 7, f"the period comes back: {body}"
    assert body["agents"][0]["down"] is None, f"one vote is withheld: {body}"
    assert body["agents"][0]["reasons"] == [
        {"code": "too_slow", "label": "Too slow", "count": None}
    ]
    assert "private words" not in res.text and "voter-secret" not in res.text, (
        "neither the text nor the voter is shown"
    )


async def test_feedback_shows_a_count_once_three_votes_stand_behind_it(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    async with signed_in_admin(web_client, db_session_factory, tmp_path) as admin:
        async with db_session_factory.begin() as db:
            for n, vote in enumerate(("down", "down", "up", "up", "up")):
                await message_feedback.record_vote(
                    db,
                    tenant_id=admin.ws.tenant_id,
                    platform="discord",
                    message_id=f"m{n}",
                    channel_id="c",
                    platform_user_id=f"voter-{n}",
                    account_id=None,
                    ma_session_id="s-unknown",
                    vote=vote,  # pyright: ignore[reportArgumentType]
                )
        res = await admin.client.get("/api/admin/feedback?days=7")

    assert res.status_code == 200, res.text
    agent = res.json()["agents"][0]
    assert (agent["up"], agent["down"]) == (3, None), f"three show, two are withheld: {agent}"
