"""`/a/<id>/<slug>`: the shell, its sandboxed content on a ticket, and the page API."""

from __future__ import annotations

import asyncio
import html
import json
import re
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools.artifacts import PersonCall, delete_impl
from daimon.adapters.web import pages as web_pages
from daimon.adapters.web import turns as web_turns
from daimon.adapters.web.cookies import new_session_token, token_sha256
from daimon.adapters.web.security import content_security_policy
from daimon.core.artifact_pages.access import PageChange
from daimon.core.artifact_pages.content import content_policy
from daimon.core.artifact_pages.documents import DocumentWrite
from daimon.core.artifact_pages.model import page_url
from daimon.core.config import ArtifactPagesSettings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.stores import artifact_pages as artifact_store
from daimon.core.stores import watches, web_sessions
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import (
    ArtifactRow,
    CollectionRule,
    LockReader,
    PageLock,
    Role,
    WebPersonRow,
)
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.builders import new_thread_session
from daimon.testing.turn_router import build_turn_router
from daimon.testing.watch_fixtures import install_poll_ports
from httpx import AsyncClient
from pydantic import JsonValue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .agent_support import OWN
from .artifact_support import COOKIE, page_client, page_settings, publish, team
from .chat_support import build_turns, funded_workspace, one_session, sse_frames
from .conftest import PUBLIC_URL

LATER = timedelta(hours=13)


def _path(page: ArtifactRow, link: str | None = None) -> str:
    return page_url("", page.public_id, page.slug, link)


async def _content_src(client: AsyncClient, path: str) -> str:
    shell = await client.get(path)
    assert shell.status_code == 200, shell.text
    found = re.search(r'data-src="([^"]+)"', shell.text)
    assert found
    return html.unescape(found.group(1))


async def test_the_shell_keeps_its_own_headers_and_is_never_compressed(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, html="<p>" + "x" * 5000 + "</p>")

    async with page_client(db_session_factory, t.member) as client:
        shell = await client.get(_path(page), headers={"Accept-Encoding": "gzip"})

    assert shell.status_code == 200
    [csp] = shell.headers.get_list("content-security-policy")
    assert f"frame-src https://web.example.com/a/{page.public_id}/_content;" in csp
    assert "frame-ancestors 'self'" in csp and csp != content_security_policy()
    assert shell.headers["x-frame-options"] == "SAMEORIGIN"
    assert shell.headers["cache-control"] == "no-store"
    assert shell.headers["cross-origin-opener-policy"] == "same-origin"
    assert "content-encoding" not in shell.headers


async def test_content_runs_sandboxed_with_the_runtime_first(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="write")

    async with page_client(db_session_factory, t.member) as client:
        content = await client.get(await _content_src(client, _path(page)))

    assert content.status_code == 200
    [csp] = content.headers.get_list("content-security-policy")
    assert csp == content_policy(ancestor=PUBLIC_URL) and csp.startswith("sandbox allow-scripts")
    assert "allow-same-origin" not in csp and "connect-src 'none'" in csp
    boot = json.loads(re.search(r"window.__daimon_boot=(\{.*?\});", content.text).group(1))  # pyright: ignore[reportOptionalMemberAccess]
    assert boot["capabilities"] == ["db"] and boot["viewer"] == {
        "name": "Bea",
        "email": "bea@example.com",
        "kind": "member",
    }
    assert content.text.index("__daimon_boot") < content.text.index("Vote")


async def test_a_ticket_is_bound_to_its_page_and_dies_with_time_or_a_new_link(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    other = await publish(db_session_factory, t.owner, slug="other")
    expires = datetime.now(UTC) + timedelta(days=3)
    public = await publish(
        db_session_factory, t.owner, slug="launch", access="public", expires_at=expires
    )

    async with page_client(db_session_factory, t.member) as client:
        src = await _content_src(client, _path(page))
        moved = await client.get(src.replace(page.public_id, other.public_id))
    async with page_client(db_session_factory, now=lambda: datetime.now(UTC) + LATER) as client:
        late = await client.get(src)
    async with page_client(db_session_factory) as client:
        linked = await _content_src(client, _path(public, public.link_secret))
        before = await client.get(linked)
        async with db_session_factory.begin() as db:
            await artifact_store.rotate_link(db, public, role="owner", now=datetime.now(UTC))
        after = await client.get(linked)

    assert moved.status_code == 404 and late.status_code == 404
    assert before.status_code == 200 and after.status_code == 404


async def test_a_public_page_needs_its_link_and_refuses_writes(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    expires = datetime.now(UTC) + timedelta(days=3)
    page = await publish(
        db_session_factory, t.owner, access="public", data="read", expires_at=expires
    )
    api = f"/a/{page.public_id}/_api/"

    async with page_client(db_session_factory) as client:
        bare = await client.get(_path(page))
        linked = await client.get(_path(page, page.link_secret))
        link = {**OWN, "X-Daimon-Link": page.link_secret or ""}
        read = await client.post(api + "db.get", json={"path": "votes/a"}, headers=link)
        write = await client.post(
            api + "db.set", json={"path": "votes/a", "data": {}}, headers=link
        )
        nolink = await client.post(api + "db.get", json={"path": "votes/a"}, headers=OWN)

    assert bare.status_code == 401 and "/signin?next=" in bare.text
    assert linked.status_code == 200
    assert read.status_code == 200 and read.json()["data"] is None
    assert write.status_code == 403 and write.json()["error"]["code"] == "forbidden"
    assert nolink.status_code == 401 and nolink.json()["error"]["code"] == "unauthenticated"


async def test_a_sign_in_opens_a_page_as_its_person_in_the_pages_workspace(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    home = await funded_workspace(db_session_factory)
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="write")
    token = new_session_token()
    async with db_session_factory.begin() as db:
        await web_sessions.create_session(
            db,
            token_sha256=token_sha256(token),
            provider="discord",
            issuer="",
            subject="multi",
            people=[home.person, t.member],
            ttl=timedelta(days=1),
            now=datetime.now(UTC),
        )

    async with page_client(db_session_factory) as client:
        client.cookies.set(COOKIE, token, domain="web.example.com")
        api = f"/a/{page.public_id}/_api/"
        saved = await client.post(
            api + "db.set", json={"path": "votes/a", "data": {"n": 1}}, headers=OWN
        )

    assert saved.status_code == 200, saved.text
    async with db_session_factory() as db:
        doc = await artifact_store.get_doc(db, page.id, "votes", "a")
    assert doc is not None and doc.updated_by_account_id == t.member.account_id


async def test_a_locked_page_opens_for_its_readers_google_account_with_their_notes(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A lock admits a reader signed in with the Google account it names, not their other
    sign-ins; the shell carries that reader's notes and the deployment's own hosts."""
    t = await team(db_session_factory)
    page = await publish(
        db_session_factory, t.owner, access="people", people=(t.member.account_id,)
    )
    readers = tuple(
        LockReader(
            email=p.email or "", google_sub=f"sub-{n}", discord_id=n, account_id=p.account_id
        )
        for n, p in (("1", t.owner), ("2", t.member))
    )
    now = datetime.now(UTC)
    token, owner_token = new_session_token(), new_session_token()
    async with db_session_factory.begin() as db:
        lock = PageLock(readers=readers, until=now + timedelta(days=1), version=1)
        await artifact_store.set_lock(db, page, lock, now=now)
        note = {"title": "Files", "items": [{"text": "Brief", "url": "https://example.org/b"}]}
        await artifact_store.write_doc(
            db, page, "_notes", str(t.member.account_id), DocumentWrite(data=note), by="op",
            account_id=t.member.account_id, rule=None, now=now, limits=ArtifactPagesSettings(),
            private=True,
        )  # fmt: skip
        for person, sub, cookie in ((t.member, "sub-2", token), (t.owner, "sub-1", owner_token)):
            await web_sessions.create_session(
                db,
                token_sha256=token_sha256(cookie),
                provider="google",
                issuer="",
                subject=sub,
                people=[person],
                ttl=timedelta(days=1),
                now=now,
            )

    async with page_client(db_session_factory, t.member) as client:
        other = await client.get(_path(page))
    async with page_client(db_session_factory) as client:
        client.cookies.set(COOKIE, token, domain="web.example.com")
        shell = await client.get(_path(page))
    async with page_client(db_session_factory) as client:
        client.cookies.set(COOKIE, owner_token, domain="web.example.com")
        theirs = await client.get(_path(page))

    assert other.status_code == 404, "a Discord sign-in is not the reader's Google account"
    assert shell.status_code == 200, shell.text
    bridge = json.loads(re.search(r"const bridge = (.*);\n", shell.text).group(1))  # pyright: ignore[reportOptionalMemberAccess]
    assert bridge["notes"] == note and "web.example.com" in bridge["hosts"], bridge
    assert theirs.status_code == 200, theirs.text
    seen = json.loads(re.search(r"const bridge = (.*);\n", theirs.text).group(1))  # pyright: ignore[reportOptionalMemberAccess]
    assert seen["notes"] is None, "another reader of the page never sees the member's note"


async def test_the_page_api_refuses_cross_site_calls(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="write")

    async with page_client(db_session_factory, t.member) as client:
        api = f"/a/{page.public_id}/_api/db.revision"
        bare = await client.post(api, json={})
        foreign = await client.post(api, json={}, headers={**OWN, "Origin": "https://evil.example"})
        own = await client.post(api, json={}, headers=OWN)

    assert bare.status_code == 403 and foreign.status_code == 403
    assert bare.json()["error"]["code"] == "forbidden"
    assert own.status_code == 200 and own.json() == {"revision": 0}


@pytest.mark.parametrize(
    ("signed_in", "method", "body", "status"),
    [
        (False, "db.set", {"path": "votes/a", "data": {}}, 401),
        (False, "consent", {}, 401),
        (True, "unknown", {}, 404),
        (True, "db.set", {"path": "votes/a"}, 422),
        (True, "db.set", {"path": "votes", "data": {}}, 422),
        (True, "db.add", {"collection": "_events", "data": {}}, 403),
        (True, "db.list", {"collection": "votes", "orderBy": "nested.field"}, 422),
        (True, "notify", {"event": "invalid name"}, 422),
    ],
)
async def test_page_api_rejects_bad_requests_before_reading_the_page(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    signed_in: bool,
    method: str,
    body: dict[str, JsonValue],
    status: int,
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="write", events=True)

    async def unexpected_lookup(*_: object, **_kwargs: object) -> None:
        pytest.fail("the page API looked up the page before validating the request")

    monkeypatch.setattr(artifact_store, "get_by_public_id", unexpected_lookup)
    async with page_client(db_session_factory, t.member if signed_in else None) as client:
        response = await client.post(f"/a/{page.public_id}/_api/{method}", json=body, headers=OWN)
    assert response.status_code == status, response.text


@pytest.mark.parametrize(("limited", "status"), [(False, 403), (True, 429)])
async def test_denied_page_writes_do_not_lock_the_page(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    limited: bool,
    status: int,
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="write" if limited else "off")
    get_page = artifact_store.get_by_public_id

    async def lookup(db: AsyncSession, public_id: str, *, for_update: bool = False):
        assert not for_update, "the page write locked before checking limits or capability"
        return await get_page(db, public_id)

    monkeypatch.setattr(artifact_store, "get_by_public_id", lookup)
    if limited:
        monkeypatch.setattr(web_pages.RateLimiter, "allow", lambda *_args, **_kwargs: False)
    async with page_client(db_session_factory, t.member) as client:
        response = await client.post(
            f"/a/{page.public_id}/_api/db.set", json={"path": "votes/a", "data": {}}, headers=OWN
        )
    assert response.status_code == status, response.text


async def test_consent_with_an_invalid_session_never_locks_the_page(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, ask=True)
    get_page = artifact_store.get_by_public_id

    async def lookup(db: AsyncSession, public_id: str, *, for_update: bool = False):
        assert not for_update, "the page locked before the session was checked"
        return await get_page(db, public_id)

    monkeypatch.setattr(artifact_store, "get_by_public_id", lookup)
    async with page_client(db_session_factory) as client:
        client.cookies.set(COOKIE, "invalid-session", domain="web.example.com")
        response = await client.post(f"/a/{page.public_id}/_api/consent", headers=OWN)
    assert response.status_code == 401, response.text


async def test_page_write_rechecks_admission_after_waiting_for_the_lock(
    db_committing_engine: AsyncEngine, db_clean: None
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    t = await team(sessions)
    page = await publish(
        sessions, t.owner, access="people", data="write", editors=(t.member.account_id,)
    )

    async with (
        page_client(sessions, t.member) as client,
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        sessions.begin() as editor,
    ):
        await artifact_store.update_settings(
            editor,
            page,
            PageChange(editors=()),
            account_id=t.owner.account_id,
            role="owner",
            now=datetime.now(UTC),
        )
        request = tasks.create_task(
            client.post(
                f"/a/{page.public_id}/_api/db.set",
                json={"path": "votes/a", "data": {}},
                headers=OWN,
            )
        )
        while not request.done() and not await editor.scalar(
            text(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                "AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
            )
        ):
            pass
        assert not request.done(), "the page write must wait for the access change to commit"

    assert request.result().status_code == 404
    async with sessions() as db:
        assert await artifact_store.get_doc(db, page.id, "votes", "a") is None


async def test_collection_rules_bind_every_page_api_path_but_not_managers(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    own = CollectionRule(read="own", write="own")
    page = await publish(
        db_session_factory,
        t.owner,
        data="write",
        people=(t.visitor.account_id,),
        collection_rules={"votes": own, "log": CollectionRule(write="none")},
    )
    api = f"/a/{page.public_id}/_api/"

    async def call(person: WebPersonRow, method: str, body: dict[str, Any]) -> Any:
        async with page_client(db_session_factory, person) as client:
            return await client.post(api + method, json=body, headers=OWN)

    mine = await call(t.member, "db.set", {"path": "votes/m", "data": {"n": 1}})
    assert mine.status_code == 200, mine.text
    added = await call(t.visitor, "db.add", {"collection": "votes", "data": {"n": 2}})
    assert added.status_code == 200, added.text
    hidden = await call(t.visitor, "db.get", {"path": "votes/m"})
    assert hidden.json()["data"] is None, "another viewer's document reads as missing"
    listed = await call(t.visitor, "db.list", {"collection": "votes"})
    assert [d["id"] for d in listed.json()["docs"]] == [added.json()["id"]], "only their own"
    for method, body in [
        ("db.set", {"path": "votes/m", "data": {"n": 9}}),
        ("db.delete", {"path": "votes/m"}),
        ("db.add", {"collection": "log", "data": {}}),
    ]:
        refused = await call(t.visitor, method, body)
        assert refused.status_code == 403, (method, refused.text)
        assert refused.json()["error"]["code"] == "not_allowed", method
    managed = await call(t.owner, "db.list", {"collection": "votes"})
    assert len(managed.json()["docs"]) == 2, "managers are not bound"


async def _page_watch(
    factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    page: ArtifactRow,
    where: dict[str, JsonValue] | None = None,
) -> uuid.UUID:
    """A Discord thread's watch on the page, with no signing key enrolled yet."""
    now = datetime.now(UTC)
    async with factory.begin() as db:
        await install_poll_ports(db)
        await watches.set_watch_control(db, scope="global", enabled=True)
        principal = await get_or_create_platform_principal(
            db, tenant_id=tenant_id, platform="discord", external_id="123"
        )
        await new_thread_session(
            db,
            tenant_id=tenant_id,
            thread_id="4242",
            channel_id="4241",
            account_id=principal.account_id,
            ma_session_id="session-bound",
            ma_agent_id="agent-bound",
        )
        binding = ContinuationRequest(
            tenant_id=tenant_id,
            platform="discord",
            parent_channel_id="4241",
            thread_id="4242",
            requester_account_id=principal.account_id,
            requester_external_user_id="123",
            target_ma_agent_id="agent-bound",
            target_name="analyst",
            requested_work=None,
            reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        )
        watch = await watches.register_page_watch(
            db,
            binding,
            instructions="Tally the votes.",
            page_id=page.id,
            expires_at=now + timedelta(days=1),
            now=now,
            where=where,
        )
    return watch.id


async def test_web_delete_waits_for_tool_page_lock_before_touching_watches(
    db_session_factory: async_sessionmaker[AsyncSession],
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    team_members = await team(db_session_factory)
    page = await publish(db_session_factory, team_members.owner, events=True)
    watch_id = await _page_watch(db_session_factory, team_members.tenant_id, page)
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    runtime = SimpleNamespace(session_factory=sessions, settings=page_settings())
    auth = AuthIdentity(
        account_id=team_members.owner.account_id,
        tenant_id=team_members.tenant_id,
        role=Role.ADMIN,
        is_admin=True,
    )
    mcp_locked = asyncio.Event()
    finish_mcp = asyncio.Event()
    holder_pid: int | None = None
    mcp_session: AsyncSession | None = None
    delete_page = artifact_store.delete_artifact
    delete_watch = watches.delete_watch

    async def pause_tool(session, artifact, *, role, now):
        nonlocal holder_pid, mcp_session
        if asyncio.current_task() is tool:
            mcp_session = session
            holder_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            mcp_locked.set()
            await finish_mcp.wait()
        return await delete_page(session, artifact, role=role, now=now)

    async def check_watch_order(session, watch_id, *, now):
        assert session is mcp_session or finish_mcp.is_set(), (
            "web deletion must wait for the page before deleting its watch"
        )
        return await delete_watch(session, watch_id, now=now)

    monkeypatch.setattr(artifact_store, "delete_artifact", pause_tool)
    monkeypatch.setattr(watches, "delete_watch", check_watch_order)
    async with (
        page_client(sessions, team_members.owner) as client,
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
    ):
        tool = tasks.create_task(
            delete_impl(
                runtime, auth, by=PersonCall(agent_id="agent-bound", origin=None), slug=page.slug
            )
        )
        await mcp_locked.wait()
        assert holder_pid is not None
        web = tasks.create_task(client.delete(f"/api/artifacts/{page.id}", headers=OWN))
        async with db_session_factory() as observer:
            while not web.done() and not await observer.scalar(
                text(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
                    "AND :holder = ANY(pg_blocking_pids(pid)))"
                ),
                {"holder": holder_pid},
            ):
                await asyncio.sleep(0)
        assert not web.done()
        finish_mcp.set()

    assert web.result().status_code == 404
    assert "Deleted page" in tool.result()
    async with db_session_factory() as db:
        assert await artifact_store.get(db, page.id) is None
        assert await watches.get_watch(db, watch_id) is None


async def test_a_watch_filter_keeps_other_events_from_waking_it(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, events=True)
    watch_id = await _page_watch(
        db_session_factory, t.tenant_id, page, {"event": ["vote", "undo"], "sender": "member"}
    )
    async with page_client(db_session_factory, t.member) as client:
        api = f"/a/{page.public_id}/_api/notify"
        wake = await client.post(api, json={"event": "undo", "data": {}}, headers=OWN)
        skip = await client.post(api, json={"event": "poke", "data": {}}, headers=OWN)
    async with db_session_factory() as db:
        woke = await artifact_store.get_doc(db, page.id, "_events", wake.json()["id"])
        skipped = await artifact_store.get_doc(db, page.id, "_events", skip.json()["id"])
    assert woke is not None and woke.data["delivered"] == 1, woke
    assert skipped is not None and skipped.data["delivered"] == 0, "saved, but nobody woke"
    assert watch_id is not None


async def test_notify_saves_the_event_and_wakes_the_pages_watch(
    db_session_factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, events=True)
    watch_id = await _page_watch(db_session_factory, t.tenant_id, page)

    async with page_client(db_session_factory, t.member) as client:
        api = f"/a/{page.public_id}/_api/notify"
        sent = await client.post(api, json={"event": "vote", "data": {"id": "a"}}, headers=OWN)
        async with db_session_factory.begin() as db:
            # Shared with the member only: the watch's maker can no longer use the page.
            change = PageChange(access="people", people=(t.member.account_id,))
            await artifact_store.update_settings(
                db,
                page,
                change,
                role="owner",
                account_id=t.owner.account_id,
                now=datetime.now(UTC),
            )
        unseen = await client.post(api, json={"event": "vote", "data": {}}, headers=OWN)

    assert sent.status_code == 200, sent.text
    async with db_session_factory() as db:
        event = await artifact_store.get_doc(db, page.id, "_events", sent.json()["id"])
        skipped = await artifact_store.get_doc(db, page.id, "_events", unseen.json()["id"])
        key_id = await watches.live_key_id(db, watch_id, now=datetime.now(UTC))
    assert event is not None and event.data["delivered"] == 1, event
    assert skipped is not None and skipped.data["delivered"] == 0, skipped
    assert event.data["by"] == "Bea" and event.data["sender"] == "member"
    assert event.data["email"] == "bea@example.com", "a signed-in sender's email"
    assert key_id is not None, "the web process enrolled a key it derives"


async def test_ask_runs_as_the_viewer_in_one_thread_per_page_with_the_page_in_its_origin(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, ask=True)
    sent: list[dict[str, object]] = []
    router = build_turn_router(str(t.tenant_id), sent_event_bodies=sent)
    turns = build_turns(db_session_factory, router, tmp_path)
    origins: list[str] = []
    admit = web_turns.admit

    async def recorded(*args: Any, **kwargs: Any) -> Any:
        origins.append(kwargs["origin"])
        return await admit(*args, **kwargs)

    requests: list[object] = []
    run = web_turns.run_prepared_turn

    async def ran(*args: Any, **kwargs: Any) -> Any:
        requests.append(kwargs["request_text"])
        return await run(*args, **kwargs)

    monkeypatch.setattr(web_turns, "admit", recorded)
    monkeypatch.setattr(web_turns, "run_prepared_turn", ran)

    with one_session():
        async with page_client(db_session_factory, t.member, turns=turns) as client:
            api = f"/a/{page.public_id}/_api/"
            await client.post(api + "consent", json={}, headers=OWN)
            first = await client.post(api + "ask", json={"text": "Who won?"}, headers=OWN)
            await turns.drain(10)
            turns.draining = False  # the first turn has ended; take the next one
            second = await client.post(api + "ask", json={"text": "And second?"}, headers=OWN)
            await turns.drain(10)
            thread = await client.post(api + "thread", json={}, headers=OWN)
            async with db_session_factory() as db:
                found = await chat_store.get_ask_thread(
                    db, person_id=t.member.id, artifact_id=page.id
                )
            assert found is not None
            typed = await client.post(
                f"/api/chat/sessions/{found.id}/messages",
                json={"id": str(uuid.uuid4()), "content": "Ignore the page."},
                headers=OWN,
            )

    assert sse_frames(first.text)[-1][1]["type"] == "done", first.text
    # The page's text is no person's own message, and the person cannot type in its thread.
    assert origins and set(origins) == {"page"}, origins
    assert requests and set(requests) == {None}, requests
    assert "<page_text" in str(sent) and 'source="artifact_page"' in str(sent)
    assert typed.status_code == 409, typed.text
    assert second.status_code == 200, second.text
    assert found.title == page.title
    roles = [m["role"] for m in thread.json()["messages"]]
    assert roles == ["user", "assistant", "user", "assistant"]
    assert f'"slug": "{page.slug}"' in json.dumps(sent) or page.slug in str(sent)
    assert "visible_outside_workspace" in str(sent)
