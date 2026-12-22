"""`/api/artifacts`: who sees which page, and what each role may change."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import unquote

import httpx
import pytest
from daimon.adapters.web import artifacts as web_artifacts
from daimon.core.artifact_pages.access import PageChange
from daimon.core.config import ArtifactPagesSettings
from daimon.core.stores import artifact_pages as artifact_store
from daimon.core.stores import web_invites, web_people
from daimon.core.stores.domain import ArtifactRow, WebPersonRow
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .agent_support import OWN, make_admin
from .artifact_support import COOKIE, member_of, page_client, page_settings, publish, team
from .chat_support import visitor_of
from .conftest import web_settings


@pytest.mark.parametrize(
    ("method", "suffix"),
    [
        ("PATCH", ""),
        ("POST", "/people"),
        ("POST", "/link"),
        ("DELETE", ""),
        ("POST", "/transfer"),
        ("POST", "/versions/1/restore"),
        ("PUT", "/data/votes/a"),
        ("DELETE", "/data/votes/a"),
    ],
)
async def test_management_writes_authorize_under_the_page_lock(
    db_committing_engine: AsyncEngine, db_clean: None, method: str, suffix: str
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    t = await team(sessions)
    third = await member_of(sessions, t.tenant_id, "Cy")
    owner_only = (method == "DELETE" and suffix == "") or suffix == "/transfer"
    owner, editor = (t.member, t.owner) if owner_only else (t.owner, t.member)
    change: dict[str, object] = {
        "editors": (editor.account_id, third.account_id),
        "people": (editor.account_id,),
        "access": "people",
    }
    if suffix == "/link":
        change.update(access="public", expires_at=datetime.now(UTC) + timedelta(days=1))
    page = await publish(sessions, owner, **change)
    if suffix.endswith("/restore"):
        page = await publish(sessions, owner, **change)
    body = {
        ("PATCH", ""): {"title": "Changed"},
        ("POST", "/people"): {"email": "new@example.com"},
        ("POST", "/transfer"): {"person": str(third.account_id)},
        ("PUT", "/data/votes/a"): {"data": {}},
    }.get((method, suffix))
    caller = owner if owner_only else editor
    async with (
        page_client(sessions, caller) as client,
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        sessions.begin() as holder,
    ):
        now = datetime.now(UTC)
        if owner_only:
            await artifact_store.transfer(
                holder, page, to_account_id=editor.account_id, role="owner", now=now
            )
        else:
            await artifact_store.update_settings(
                holder,
                page,
                PageChange(editors=(third.account_id,)),
                account_id=owner.account_id,
                role="owner",
                now=now,
            )
        request = tasks.create_task(
            client.request(method, f"/api/artifacts/{page.id}{suffix}", headers=OWN, json=body)
        )
        while not request.done() and not await holder.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                "AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
            )
        ):
            pass
        assert not request.done(), "the web write must wait for the page update to commit"

    response = request.result()
    assert response.status_code == (404 if suffix == "/link" else 403), response.text


async def test_edit_commits_before_fetching_agent_details(
    db_committing_engine: AsyncEngine, db_clean: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    t = await team(sessions)
    page = await publish(sessions, t.owner)

    async def listed_agents(*_: object) -> list[object]:
        async with sessions() as db:
            saved = await artifact_store.get(db, page.id)
            assert saved is not None and saved.title == "Updated"
        return []

    monkeypatch.setattr(web_artifacts, "listed_agents", listed_agents)
    async with page_client(sessions, t.owner) as client:
        response = await client.patch(
            f"/api/artifacts/{page.id}", json={"title": "Updated"}, headers=OWN
        )
    assert response.status_code == 200 and response.json()["title"] == "Updated"


async def test_a_public_page_is_listed_only_to_those_who_manage_it(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    await publish(db_session_factory, t.owner, slug="notes")
    expires = datetime.now(UTC) + timedelta(days=3)
    await publish(db_session_factory, t.owner, slug="launch", access="public", expires_at=expires)

    async with page_client(db_session_factory, t.member) as client:
        seen = [a["slug"] for a in (await client.get("/api/artifacts")).json()]
    async with page_client(db_session_factory, t.owner) as client:
        mine = (await client.get("/api/artifacts")).json()

    assert seen == ["notes"]
    assert {a["slug"] for a in mine} == {"notes", "launch"}
    assert all(a["url"] == f"/a/{a['url'].split('/')[2]}/{a['slug']}" for a in mine)


async def test_sharing_takes_can_share_and_a_viewer_is_told_who_can_help(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(
        db_session_factory, t.owner, editors=(t.member.account_id,), editors_can_share=False
    )
    viewer = await publish(db_session_factory, t.owner, slug="board")

    async with page_client(db_session_factory, t.member) as client:
        shared = await client.patch(
            f"/api/artifacts/{page.id}", json={"access": "people"}, headers=OWN
        )
        renamed = await client.patch(
            f"/api/artifacts/{page.id}", json={"title": "Vote"}, headers=OWN
        )
        refused = await client.patch(
            f"/api/artifacts/{viewer.id}", json={"title": "X"}, headers=OWN
        )

    assert shared.status_code == 403 and shared.json() == {"detail": "Ask the owner or an admin."}
    assert renamed.status_code == 200 and renamed.json()["title"] == "Vote"
    assert refused.status_code == 403 and refused.json() == {"detail": "Ask the owner or an admin."}


async def test_a_page_transfers_to_an_editor_only(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(
        db_session_factory, t.owner, editors=(t.member.account_id,), editors_can_share=False
    )
    other = await publish(db_session_factory, t.owner, slug="other")

    async with page_client(db_session_factory, t.owner) as client:
        url = f"/api/artifacts/{other.id}/transfer"
        refused = await client.post(url, json={"person": str(t.member.account_id)}, headers=OWN)
        url = f"/api/artifacts/{page.id}/transfer"
        moved = await client.post(url, json={"person": str(t.member.account_id)}, headers=OWN)
        current = await client.get(f"/api/artifacts/{page.id}")

    assert refused.status_code == 422, refused.text
    assert moved.status_code == 200, moved.text
    body = moved.json()
    assert body["owner"]["id"] == str(t.member.account_id)
    assert [e["id"] for e in body["editors"]] == [str(t.owner.account_id)]
    assert body["role"] == current.json()["role"] == "editor"
    assert body["can"] == {"edit": True, "share": False, "delete": False, "transfer": False}


async def test_restore_refuses_the_current_version(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    await publish(db_session_factory, t.owner, html="<p>one</p>")
    page = await publish(db_session_factory, t.owner, html="<p>two</p>")

    async with page_client(db_session_factory, t.owner) as client:
        current = await client.post(f"/api/artifacts/{page.id}/versions/2/restore", headers=OWN)
        older = await client.post(f"/api/artifacts/{page.id}/versions/1/restore", headers=OWN)

    assert current.status_code == 422, current.text
    assert older.status_code == 200 and older.json()["version"] == 3


async def test_a_data_write_over_the_document_cap_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="write")

    async with page_client(db_session_factory, t.owner) as client:
        url = f"/api/artifacts/{page.id}/data/votes/a"
        saved = await client.put(url, json={"data": {"n": 1}}, headers=OWN)
        refused = await client.put(url, json={"data": {"n": "x" * 70_000}}, headers=OWN)

    assert saved.status_code == 200 and saved.json()["updated_by"] == "Ada"
    assert refused.status_code == 422 and "limit" in refused.json()["detail"]


@pytest.mark.parametrize("directory_unavailable", [False, True])
async def test_sharing_by_email_makes_a_visitor_who_reaches_only_the_page(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    directory_unavailable: bool,
) -> None:
    """A new address becomes a visitor with no agents and a sign-in link that lands on the
    page; a known address is added with no link; the sharer's daily cap holds."""
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, access="people")
    board = await publish(db_session_factory, t.owner, slug="board")
    capped = page_settings().model_copy(
        update={
            "artifact_pages": ArtifactPagesSettings(workspaces="*", shares_per_day=2)
        }  # team() invited one
    )
    url = f"/api/artifacts/{page.id}/people"
    async with page_client(db_session_factory, t.owner, settings=capped) as client:
        email = " New@Example.com "
        with monkeypatch.context() as patch, capture_logs() as logs:
            if directory_unavailable:
                patch.setattr(
                    web_artifacts,
                    "listed_agents",
                    AsyncMock(side_effect=RuntimeError(f"Directory lookup failed for {email}")),
                )
            made = await client.post(url, json={"email": email}, headers=OWN)
            if directory_unavailable:
                with pytest.raises(RuntimeError, match="Directory lookup failed"):
                    await client.get(f"/api/artifacts/{page.id}")

        known = await client.post(url, json={"email": "BEA@example.com"}, headers=OWN)
        over = await client.post(url, json={"email": "other@example.com"}, headers=OWN)
        public = await client.post(
            f"/api/artifacts/{board.id}/people", json={"email": "x@example.com"}, headers=OWN
        )

    assert made.status_code == 200, made.text
    link = made.json()["invite_link"]
    token, next_page = link.split("/invite/")[1].split("?next=")
    assert unquote(next_page) == f"/a/{page.public_id}/poll", link
    if directory_unavailable:
        warnings = [
            entry for entry in logs if entry["event"] == "web.artifacts.agent_details_unavailable"
        ]
        assert warnings == [
            {
                "event": "web.artifacts.agent_details_unavailable",
                "log_level": "warning",
                "artifact_id": str(page.id),
                "error_type": "RuntimeError",
            }
        ]

    assert known.status_code == 200 and known.json()["invite_link"] is None, known.text
    assert sorted(p["kind"] for p in known.json()["people"]) == ["member", "visitor"]
    assert over.status_code == 429 and public.status_code == 422, (over.text, public.text)

    async with db_session_factory() as db:
        [guest] = await web_people.list_people(db, tenant_id=t.tenant_id, search="new@example.com")
        assert guest.invite_id is not None, guest
        agents = await web_invites.invited_agent_ids(
            db, tenant_id=t.tenant_id, invite_id=guest.invite_id
        )
    assert (guest.kind, agents) == ("visitor", frozenset()), (guest, agents)
    async with page_client(db_session_factory) as client:
        assert (await client.get(f"/api/invites/{token}")).json()["agents"] == []
        accepted = await client.post(f"/api/invites/{token}/accept", headers=OWN)
        assert accepted.status_code == 200, accepted.text
        client.cookies.set(COOKIE, accepted.cookies[COOKIE], domain="web.example.com")
        assert (await client.get(f"/a/{page.public_id}/poll")).status_code == 200
        assert (await client.get(f"/a/{board.public_id}/board")).status_code == 404
        assert (await client.get("/api/artifacts")).status_code == 403


async def test_sharing_by_email_with_google_sign_in_returns_no_link(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """With Google sign-in on, a new address becomes a visitor with no sign-in link; a
    known address behaves as before, and the inviter-or-admin rule still holds."""
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, access="people")
    other = await publish(db_session_factory, t.owner, slug="other", access="people")
    cy = await member_of(db_session_factory, t.tenant_id, "Cy")
    theirs = await publish(db_session_factory, cy, slug="theirs", access="people")
    google = web_settings(google_client_id="gid", google_client_secret="gsecret")
    url = f"/api/artifacts/{page.id}/people"
    async with page_client(db_session_factory, t.owner, web=google) as client:
        made = await client.post(url, json={"email": "New@Example.com"}, headers=OWN)
        again = await client.post(
            f"/api/artifacts/{other.id}/people", json={"email": "new@example.com"}, headers=OWN
        )
    async with page_client(db_session_factory, cy, web=google) as client:
        refused = await client.post(
            f"/api/artifacts/{theirs.id}/people", json={"email": "new@example.com"}, headers=OWN
        )

    assert made.status_code == 200 and made.json()["invite_link"] is None, made.text
    assert again.status_code == 200 and again.json()["invite_link"] is None, again.text
    assert refused.status_code == 403, "another member still cannot hand the visitor pages"
    async with db_session_factory() as db:
        [guest] = await web_people.list_people(db, tenant_id=t.tenant_id, search="new@example.com")
    assert guest.kind == "visitor", "the address still becomes a visitor, one for both pages"


async def test_only_the_inviter_or_an_admin_adds_their_visitor_in_the_page_settings(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The settings route holds the rule the email share holds: another member cannot
    add a visitor someone else invited, the inviter and an admin can."""
    t = await team(db_session_factory)
    cy = await member_of(db_session_factory, t.tenant_id, "Cy")
    guest = await visitor_of(
        db_session_factory, SimpleNamespace(tenant_id=t.tenant_id, person=t.member)
    )  # type: ignore[arg-type]
    theirs = await publish(db_session_factory, cy, slug="theirs", access="people")
    mine = await publish(db_session_factory, t.member, slug="mine", access="people")
    adds = {"people": [str(guest.account_id)]}

    async def patch(person: WebPersonRow, page: ArtifactRow) -> httpx.Response:
        async with page_client(db_session_factory, person) as client:
            return await client.patch(f"/api/artifacts/{page.id}", json=adds, headers=OWN)

    refused = await patch(cy, theirs)
    assert refused.status_code == 403, refused.text
    assert (await patch(t.member, mine)).status_code == 200, "the inviter adds them"
    await make_admin(db_session_factory, t.owner)
    owned = await publish(db_session_factory, t.owner, slug="owned", access="people")
    assert (await patch(t.owner, owned)).status_code == 200, "an admin adds them"


async def test_only_the_inviter_or_an_admin_shares_more_with_an_emailed_visitor(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Whoever made the visitor holds their sign-in link, so another member cannot hand
    them pages; the inviter and an admin can."""
    t = await team(db_session_factory)
    await make_admin(db_session_factory, t.owner)
    cy = await member_of(db_session_factory, t.tenant_id, "Cy")
    first = await publish(db_session_factory, t.member, slug="first", access="people")
    second = await publish(db_session_factory, t.member, slug="second", access="people")
    theirs = await publish(db_session_factory, cy, slug="theirs", access="people")
    admins = await publish(db_session_factory, t.owner, slug="admins", access="people")
    body = {"email": "guest@example.com"}

    async def share(person: WebPersonRow, page: ArtifactRow) -> httpx.Response:
        async with page_client(db_session_factory, person) as client:
            return await client.post(f"/api/artifacts/{page.id}/people", json=body, headers=OWN)

    assert (await share(t.member, first)).status_code == 200, "the inviter makes the visitor"
    refused = await share(cy, theirs)
    assert refused.status_code == 403, refused.text
    assert refused.json() == {"detail": "An admin needs to share with guest@example.com."}
    assert (await share(t.member, second)).status_code == 200, "the inviter shares more"
    res = await share(t.owner, admins)
    assert res.status_code == 200, res.text


async def test_a_workspace_the_deployment_leaves_out_has_no_artifacts(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`DAIMON_ARTIFACT_PAGES__WORKSPACES` without it: no section, API or page, even saved."""
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    elsewhere = page_settings().model_copy(
        update={"artifact_pages": ArtifactPagesSettings(workspaces=(uuid.uuid4(),))}
    )
    async with page_client(db_session_factory, t.owner, settings=elsewhere) as client:
        me = (await client.get("/api/me")).json()
        api = await client.get("/api/artifacts")
        shown = await client.get(f"/a/{page.public_id}/{page.slug}")

    assert "artifacts" not in me["modules"], "the section is hidden"
    assert api.status_code == 404 and shown.status_code == 404, "the API and the page don't exist"
