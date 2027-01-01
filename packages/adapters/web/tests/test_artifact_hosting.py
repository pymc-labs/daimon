"""Where page code runs and what reaches the viewer: the content host, the error pages,
`me()`, the viewer's consent to asks, version thumbnails and the page pool."""

from __future__ import annotations

import html
import json
import re
import struct
import uuid
import zlib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from daimon.core._models import Artifact
from daimon.core.artifact_pages import tickets
from daimon.core.artifact_pages.model import page_url
from daimon.core.artifact_pages.tickets import fernet_of
from daimon.core.config import ArtifactPagesSettings
from daimon.core.stores.domain import ArtifactRow
from daimon.testing.turn_router import AGENT_ID, build_turn_router
from httpx import AsyncClient, Response
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import OWN
from .artifact_support import HTML, KEYS, page_client, page_settings, publish, team
from .chat_support import build_turns, funded_workspace, one_session, sse_frames
from .conftest import web_settings

PAGES = "https://{id}.pages.example.net"


def _path(page: ArtifactRow, link: str | None = None) -> str:
    return page_url("", page.public_id, page.slug, link)


def _src(shell: Response) -> str:
    found = re.search(r'data-src="([^"]+)"', shell.text)
    assert found, shell.text
    return html.unescape(found.group(1))


def _bridge(shell: Response) -> dict[str, Any]:
    found = re.search(r"const bridge = (\{.*?\});\n", shell.text)
    assert found, "the shell carries its bridge"
    return json.loads(found.group(1))


def _card(page: Response) -> tuple[int, str, str]:
    title = re.search(r"<h1>(.*?)</h1>", page.text)
    text = re.search(r"<p>(.*?)</p>", page.text)
    assert title and text, page.text
    return page.status_code, html.unescape(title.group(1)), html.unescape(text.group(1))


def _png(width: int, height: int) -> bytes:
    def chunk(kind: bytes, data: bytes) -> bytes:
        body = kind + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body))

    rows = b"".join(b"\0" + b"\xff" * 3 * width for _ in range(height))
    header = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", header)
        + chunk(b"IDAT", zlib.compress(rows))
        + chunk(b"IEND", b"")
    )


async def test_a_content_host_gives_each_page_its_own_origin_and_serves_nothing_else(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    other = await publish(db_session_factory, t.owner, slug="other")
    web = web_settings(artifact_content_url=PAGES)
    own = f"https://{page.public_id}.pages.example.net"

    async with page_client(db_session_factory, t.member, web=web) as client:
        shell = await client.get(_path(page))
        src = _src(shell)
        path = src.removeprefix(own)
        content = await client.get(path, headers={"Host": f"{page.public_id}.pages.example.net"})
        swapped = await client.get(path, headers={"Host": f"{other.public_id}.pages.example.net"})
        app_route = await client.get(
            "/api/me", headers={"Host": f"{page.public_id}.pages.example.net"}
        )
        on_app = await client.get(path)
        elsewhere = await client.get(_path(page) + "?v=1", headers={"Host": "old.example.org"})

    assert src.startswith(own + f"/a/{page.public_id}/_content?t="), src
    assert 'sandbox="allow-scripts allow-forms allow-modals allow-downloads allow-same-origin"' in (
        shell.text
    )
    assert (
        f"frame-src {own}/a/{page.public_id}/_content;" in shell.headers["content-security-policy"]
    )
    assert content.status_code == 200, content.text
    csp = content.headers["content-security-policy"]
    assert "allow-same-origin" in csp, csp
    assert (
        "frame-src https://www.youtube.com/embed/ https://www.youtube-nocookie.com/embed/ " in csp
    )
    assert "https://drive.google.com/file/;" in csp and "drive.google.com;" not in csp, csp
    assert "frame-ancestors https://web.example.com;" in csp and "connect-src 'none'" in csp, csp
    assert content.headers["referrer-policy"] == "strict-origin"
    assert "x-frame-options" not in content.headers, "frame-ancestors names the shell's origin"
    assert swapped.status_code == 404, "one page's host never serves another page"
    assert app_route.status_code == 404, "the content host serves page content only"
    assert on_app.status_code == 404, (
        "with a content host, page code never runs on the app's origin"
    )
    assert elsewhere.status_code == 308
    assert elsewhere.headers["location"] == f"https://web.example.com{_path(page)}?v=1"


async def test_the_page_site_moves_imported_addresses_and_signs_in_with_google_alone(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    async with db_session_factory.begin() as db:
        await db.execute(
            update(Artifact)
            .where(Artifact.id == page.id)
            .values(imported_from="https://site.example.org/a/q3-plan")
        )
    web = web_settings(
        artifact_site_url="https://site.example.org", google_client_id="g", google_client_secret="s"
    )
    site = {"Host": "site.example.org"}

    async with page_client(db_session_factory, None, web=web) as client:
        moved = await client.get("/a/q3-plan?key=abc&x=1", headers=site)
        other = await client.get("/api/me", headers=site)
        shell = await client.get(_path(page), headers=site)
        start = await client.get("/a/_auth/start?next=/a/x", headers=site)
        app_start = await client.get("/a/_auth/start?next=/a/x")
        providers = (await client.get("/auth/providers")).json()
        cross = await client.post(f"/a/{page.public_id}/_api/event", headers={**OWN, **site})

    assert moved.status_code == 308
    assert moved.headers["location"] == f"https://site.example.org{_path(page)}?k=abc&x=1"
    assert other.status_code == 404, "the site answers only pages"
    assert "/a/_auth/start?next=" in shell.text, "the site's own sign-in"
    assert f"https://web.example.com{_path(page)}" in shell.text, "members open it in the app"
    assert (
        "redirect_uri=https%3A%2F%2Fsite.example.org%2Fa%2F_auth%2Fcallback"
        in (start.headers["location"])
    )
    assert app_start.status_code == 404, "Google sign-in is the site's alone"
    assert all(p["id"] != "google" for p in providers)
    assert cross.status_code == 403, "a write on the site comes from the site"


async def test_the_opaque_sandbox_opens_no_popups_and_adds_the_operators_hosts(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    web = web_settings(artifact_asset_hosts="https://cdn.example.org")

    async with page_client(db_session_factory, t.member, web=web) as client:
        shell = await client.get(_path(page))
        content = await client.get(_src(shell))

    csp = content.headers["content-security-policy"]
    assert "allow-popups" not in csp and "allow-same-origin" not in csp, csp
    assert "allow-popups" not in shell.text, "the frame opens nothing; the shell asks first"
    assert "frame-src 'none'" in csp and "webrtc 'block'" in csp, csp
    assert "script-src 'unsafe-inline' 'unsafe-eval'" in csp and "https://cdn.example.org" in csp
    assert "res.cloudinary.com" not in csp, "no host that fetches any URL for a page"
    assert content.headers["x-dns-prefetch-control"] == "off"
    # The frame can only ever hold this page's content: it cannot navigate itself away.
    pin = f"frame-src https://web.example.com/a/{page.public_id}/_content;"
    assert pin in shell.headers["content-security-policy"]


async def test_error_pages_say_why_without_telling_missing_from_unshared(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    home = await funded_workspace(db_session_factory)
    page = await publish(db_session_factory, t.owner, slug="board")

    async with page_client(db_session_factory) as client:
        signed_out = await client.get(_path(page))
        bad_link = await client.get(_path(page, "not-the-link"))
    async with page_client(db_session_factory, home.person) as client:
        unshared = await client.get(_path(page))
        missing = await client.get("/a/zzzzzzzzzz/board")

    assert signed_out.status_code == 401
    assert f'const next = "/a/{page.public_id}/board";' in signed_out.text, "sign-in keeps the page"
    assert "location.hash" in signed_out.text, "and the #section the server never sees"
    assert _card(bad_link)[1] == "This link doesn't work"
    assert _card(unshared) == (404, "No access", "ada@example.com can't open this page.")
    assert _card(missing) == _card(unshared), "a missing page answers as an unshared one"
    assert 'id="switch"' in unshared.text and "/auth/logout" in unshared.text


async def test_me_tells_a_signed_in_viewer_their_email(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, data="read")

    async with page_client(db_session_factory, t.member) as client:
        content = await client.get(_src(await client.get(_path(page))))

    boot = re.search(r"window.__daimon_boot=(\{.*?\});", content.text)
    assert boot, content.text
    viewer = json.loads(boot.group(1))["viewer"]
    assert viewer == {"name": "Bea", "email": "bea@example.com", "kind": "member"}, viewer


class _Spy:
    """The page pool, counting the sessions page routes open on it."""

    def __init__(self, factory: async_sessionmaker[AsyncSession]) -> None:
        self.factory, self.opened = factory, 0

    def __call__(self) -> AsyncSession:
        self.opened += 1
        return self.factory()

    def begin(self) -> Any:
        self.opened += 1
        return self.factory.begin()


async def test_an_ask_needs_the_viewers_consent_for_the_current_version(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, ask=True)
    router = build_turn_router(str(t.tenant_id))
    turns = build_turns(db_session_factory, router, tmp_path)
    pool = _Spy(db_session_factory)
    api = f"/a/{page.public_id}/_api/"

    async def ask(client: AsyncClient) -> Response:
        answer = await client.post(api + "ask", json={"text": "Who won?"}, headers=OWN)
        await turns.drain(10)
        turns.draining = False
        return answer

    with one_session():
        async with page_client(
            db_session_factory, t.member, turns=turns, page_sessionmaker=pool
        ) as client:
            unasked = await ask(client)
            allowed = await client.post(api + "consent", json={}, headers=OWN)
            asked = await ask(client)
            state = await client.get(f"/api/artifacts/{page.id}/consent")
            await publish(db_session_factory, t.owner, html="<p>New</p>", ask=True)
            republished = await ask(client)
            await client.post(api + "consent", json={"version": 2}, headers=OWN)
            revoked = await client.delete(f"/api/artifacts/{page.id}/consent", headers=OWN)
            after = await ask(client)

    assert unasked.status_code == 403, unasked.text
    assert unasked.json()["error"]["consent"], "the shell names the agent on its sheet"
    assert allowed.status_code == 200 and asked.status_code == 200, asked.text
    assert sse_frames(asked.text)[-1][1]["type"] == "done", asked.text
    assert state.json() == {"allowed": True}
    assert republished.status_code == 403, "a new version asks again"
    assert revoked.status_code == 204 and after.status_code == 403, "revoked in the web app"
    assert pool.opened >= 5, "page routes use the page pool"


CHANGED = "Open the current version of this page before allowing it to ask."


async def test_a_page_that_is_not_the_latest_version_cannot_be_allowed_to_ask(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """A tab opened before the page was published again, and its owner's look at version 1."""
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, ask=True)
    turns = build_turns(db_session_factory, build_turn_router(str(t.tenant_id)), tmp_path)
    address, api = f"/a/{page.public_id}/{page.slug}", f"/a/{page.public_id}/_api/"

    async def refused(client: AsyncClient, seen: dict[str, object]) -> None:
        for call, body in (("ask", {"text": "Who won?", **seen}), ("consent", seen)):
            answer = await client.post(api + call, json=body, headers=OWN)
            assert answer.status_code == 403, answer.text
            # `outdated` has the shell say it: page code may ignore the refusal.
            assert answer.json()["error"] == {
                "code": "forbidden",
                "message": CHANGED,
                "outdated": True,
            }
        state = await client.get(f"/api/artifacts/{page.id}/consent")
        assert state.json() == {"allowed": False}

    async with page_client(db_session_factory, t.member, turns=turns) as client:
        tab = _bridge(await client.get(address))["version"]
        await publish(db_session_factory, t.owner, html="<p>New</p>", ask=True)
        assert tab == 1
        await refused(client, {"version": tab})
        await refused(client, {})  # a page opened before the release sends no version
        reloaded = _bridge(await client.get(address))["version"]
        assert reloaded == 2
        yes = await client.post(api + "consent", json={"version": reloaded}, headers=OWN)
        state = await client.get(f"/api/artifacts/{page.id}/consent")
        assert (yes.status_code, state.json()) == (200, {"allowed": True})
    async with page_client(db_session_factory, t.owner, turns=turns) as client:
        earlier = _bridge(await client.get(address, params={"v": 1}))["version"]
        assert earlier == 1
        await refused(client, {"version": earlier})


async def test_an_allow_counts_only_for_the_agent_and_version_its_sheet_was_for(
    db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The page moves to another agent, or is published again, while the sheet is open."""
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner, ask=True)
    turns = build_turns(db_session_factory, build_turn_router(str(t.tenant_id)), tmp_path)
    api = f"/a/{page.public_id}/_api/"

    async def moved_to(agent_id: str) -> None:
        async with db_session_factory.begin() as db:
            await db.execute(
                update(Artifact).where(Artifact.id == page.id).values(agent_id=agent_id)
            )

    async with page_client(db_session_factory, t.member, turns=turns) as client:

        async def allowed() -> bool:
            answer = await client.get(f"/api/artifacts/{page.id}/consent")
            return answer.json() == {"allowed": True}

        sheet = await client.post(api + "ask", json={"text": "Who won?"}, headers=OWN)
        error = sheet.json()["error"]
        assert error["agent_id"] == AGENT_ID
        named = {"agent_id": AGENT_ID, "version": 1}
        await moved_to("ag_other")
        late = await client.post(api + "consent", json=named, headers=OWN)
        assert (late.status_code, late.json()["error"]["message"]) == (
            403,
            "Allow this page to ask first.",
        )
        assert await allowed() is False
        await moved_to(AGENT_ID)
        yes = await client.post(api + "consent", json=named, headers=OWN)
        assert (yes.status_code, await allowed()) == (200, True)
        await publish(db_session_factory, t.owner, html="<p>New</p>", ask=True)
        late = await client.post(api + "consent", json=named, headers=OWN)
        assert (late.status_code, late.json()["error"]["message"]) == (403, CHANGED)
        assert await allowed() is False
        newer = {"agent_id": AGENT_ID, "version": 2}
        yes = await client.post(api + "consent", json=newer, headers=OWN)
        assert (yes.status_code, await allowed()) == (200, True)


async def test_a_managers_preview_sets_a_thumbnail_everyone_who_opens_the_page_sees(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    url = f"/api/artifacts/{page.id}/versions/1/thumbnail"
    headers = {**OWN, "Content-Type": "image/png"}

    async with page_client(db_session_factory, t.owner) as client:
        before = _bridge(await client.get(_path(page)))["thumbnail"]
        bad = await client.put(url, content=b"<svg/>", headers=headers)
        huge = await client.put(url, content=_png(4000, 16), headers=headers)
        saved = await client.put(url, content=_png(64, 40), headers=headers)
        after = _bridge(await client.get(_path(page)))["thumbnail"]
    async with page_client(db_session_factory, t.member) as client:
        viewer_bridge = _bridge(await client.get(_path(page)))["thumbnail"]
        refused = await client.put(url, content=_png(64, 40), headers=headers)
        shown = await client.get(url)
        none = await client.get(f"/api/artifacts/{page.id}/versions/2/thumbnail")
    await publish(db_session_factory, t.owner, html=HTML + "<!-- v2 -->")
    async with page_client(db_session_factory, t.member) as client:
        old_for_viewer = await client.get(url)
    async with page_client(db_session_factory, t.owner) as client:
        old_for_manager = await client.get(url)

    assert before == url and after is None, "captured once, by a manager's preview"
    assert bad.status_code == 422 and huge.status_code == 422, "only a thumbnail-sized PNG"
    assert saved.status_code == 204, saved.text
    assert viewer_bridge is None and refused.status_code == 403, "viewers never set one"
    assert shown.status_code == 200 and shown.content == _png(64, 40)
    assert shown.headers["content-type"] == "image/png"
    assert shown.headers["x-content-type-options"] == "nosniff"
    assert none.status_code == 404
    assert old_for_viewer.status_code == 404, "older versions are for those who manage the page"
    assert old_for_manager.status_code == 200


async def test_a_page_with_data_or_asks_is_never_captured(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    async with page_client(db_session_factory, t.owner) as client:
        for slug, change in (("data", {"data": "read"}), ("asks", {"ask": True})):
            page = await publish(db_session_factory, t.owner, slug=slug, **change)
            thumbnail = _bridge(await client.get(_path(page)))["thumbnail"]
            assert thumbnail is None, f"a page with {slug} shows data the picture would keep"
            put = await client.put(
                f"/api/artifacts/{page.id}/versions/1/thumbnail",
                content=_png(64, 40),
                headers={**OWN, "Content-Type": "image/png"},
            )
            assert put.status_code == 409, f"a page with {slug} keeps no thumbnail: {put.text}"


async def test_a_shared_content_host_never_captures_a_thumbnail(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """One host's storage holds every page's, so a picture of one could show another's."""
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    shared = web_settings(
        artifact_content_url="https://pages.example.net", artifact_content_shared_host=True
    )
    async with page_client(db_session_factory, t.owner, web=shared) as client:
        assert _bridge(await client.get(_path(page)))["thumbnail"] is None, "no capture"


async def test_a_source_link_is_not_found_where_pages_do_not_exist(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    t = await team(db_session_factory)
    page = await publish(db_session_factory, t.owner)
    ticket = tickets.Ticket(purpose="source", artifact_id=page.id, version=1)
    url = f"/a/{page.public_id}/_source?t={tickets.seal(fernet_of(KEYS), ticket, now=datetime.now(UTC))}"
    elsewhere = page_settings().model_copy(
        update={"artifact_pages": ArtifactPagesSettings(workspaces=(uuid.uuid4(),))}
    )
    async with page_client(db_session_factory, t.owner) as client:
        shown = await client.get(url)
    async with page_client(db_session_factory, t.owner, settings=elsewhere) as client:
        absent = await client.get(url)
    assert shown.status_code == 200 and absent.status_code == 404, "the link needs pages here"
