"""`/api/profile/*`: a person's own data, and nobody else's."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from daimon.core.config import Settings
from daimon.core.features.registry import BACKEND_NAMES
from daimon.core.platform_words import WORDS
from daimon.core.stores import (
    accounts,
    erasure_work,
    mcp_tokens,
    privacy_session_deletes,
    tenants,
    web_chat,
    web_identities,
    web_people,
    web_sessions,
    workspace_members,
)
from daimon.core.stores.domain import CHAT_PLATFORMS, Platform, WebPersonRow
from daimon.core.web_admin import token_sha256
from daimon.core.web_identity import PLATFORM_OF, VerifiedIdentity, link_web_identity
from daimon.testing.factories import (
    enable_all_providers,
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.turn_router import build_turn_router
from mux.profiles import (
    INLINE_REUSE,
    MANAGED_AGENTS,
    PERSISTENT_WORKSPACE,
    PROVIDER_LABELS,
)
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .chat_support import (
    Workspace,
    build_turns,
    funded_workspace,
    new_thread,
    signed_in,
    visitor_of,
)
from .conftest import (
    PUBLIC_URL,
    WebClientFactory,
    discord_settings,
    fake_discord,
    sign_in,
    web_settings,
)

_OWN = {"X-Daimon-Web": "1", "Origin": PUBLIC_URL}
_SESSION = "__Host-daimon_web"


class Rig:
    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        tmp_path: Path,
        web_client: WebClientFactory,
    ) -> None:
        self.factory, self.tmp_path, self.web_client = factory, tmp_path, web_client

    @asynccontextmanager
    async def open(
        self, *, delete_enabled: bool = True, visitor: bool = False
    ) -> AsyncIterator[tuple[httpx.AsyncClient, Workspace]]:
        ws = await funded_workspace(self.factory)
        if visitor:
            ws = Workspace(ws.tenant_id, await visitor_of(self.factory, ws))
        turns = build_turns(self.factory, build_turn_router(str(ws.tenant_id)), self.tmp_path)
        token = await signed_in(self.factory, ws.person)
        settings = Settings(
            _env_file=None,  # pyright: ignore[reportCallIssue]
            database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
            privacy={"delete_enabled": delete_enabled},  # pyright: ignore[reportArgumentType]
        )
        async with self.web_client(
            web_settings(), sessionmaker=self.factory, turns=turns, settings=settings
        ) as client:
            client.cookies.set(_SESSION, token, domain="web.example.com")
            client.headers.update(_OWN)
            yield client, ws


@pytest.fixture
def rig(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> Rig:
    return Rig(db_session_factory, tmp_path, web_client)


async def _key(
    factory: async_sessionmaker[AsyncSession], person: WebPersonRow, *, purpose: str = "coding"
) -> uuid.UUID:
    jti = uuid.uuid4()
    async with factory.begin() as db:
        await mcp_tokens.create_mcp_token_row(
            db,
            jti=jti,
            account_id=person.account_id,
            tenant_id=person.tenant_id,
            agent_id=str(uuid.uuid4()),
            label=None,
            created_at=datetime.now(UTC),
            purpose="coding" if purpose == "coding" else None,
        )
    return jti


async def test_signed_out_callers_are_refused(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        client.cookies.clear()
        assert (await client.get("/api/profile")).status_code == 401
        refused = await client.post(
            "/api/profile/delete",
            json={"confirm": ws.person.display_name, "account_id": str(ws.person.account_id)},
        )
        assert refused.status_code == 401, refused.text
        assert refused.json() == {"detail": "Sign in to continue."}
        assert "X-Daimon-Error" not in refused.headers


async def test_the_profile_lists_the_persons_own_sign_ins_and_keys(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        mine = await _key(rig.factory, ws.person)
        other = await funded_workspace(rig.factory)
        await _key(rig.factory, other.person)
        res = await client.get("/api/profile")
        assert res.status_code == 200, res.text
        body = res.json()
    assert body["name"] == "Ada", f"the profile names the person: {body}"
    assert [k["id"] for k in body["keys"]] == [str(mine)], f"only their own keys list: {body}"
    assert len(body["sign_ins"]) == 1, f"one sign-in is linked: {body}"
    assert body["memory"] == [] and body["connections"] == [], f"nothing else is held: {body}"


async def test_a_person_revokes_their_own_key_and_never_anothers(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        mine = await _key(rig.factory, ws.person)
        other = await funded_workspace(rig.factory)
        theirs = await _key(rig.factory, other.person)
        assert (await client.delete(f"/api/profile/keys/{theirs}")).status_code == 404, (
            "another person's key is not reachable"
        )
        assert (await client.delete(f"/api/profile/keys/{mine}")).status_code == 200
        assert (await client.get("/api/profile")).json()["keys"] == [], "the revoked key is gone"
        async with rig.factory() as db:
            row = await mcp_tokens.get_mcp_token(db, jti=theirs)
        assert row is not None and row.revoked_at is None, "the other key is untouched"


async def test_the_last_sign_in_stays_and_a_spare_can_go(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        only = (await client.get("/api/profile")).json()["sign_ins"][0]["id"]
        refused = await client.delete(f"/api/profile/sign-ins/{only}")
        assert refused.status_code == 409, f"the last sign-in is kept: {refused.text}"
        async with rig.factory.begin() as db:
            await web_identities.link_identity(
                db,
                tenant_id=ws.tenant_id,
                person_id=ws.person.id,
                provider="github",
                issuer="",
                subject="gh-1",
                label="ada",
                groups=(),
            )
        spare = next(
            i["id"]
            for i in (await client.get("/api/profile")).json()["sign_ins"]
            if i["provider"] == "github"
        )
        assert (await client.delete(f"/api/profile/sign-ins/{spare}")).status_code == 200
        assert len((await client.get("/api/profile")).json()["sign_ins"]) == 1


def _assert_preview_identity(
    preview: dict[str, object],
    person: WebPersonRow,
    place_label: str,
    *,
    workspace_name: str | None = None,
) -> None:
    assert set(preview) == {
        "enabled",
        "scope",
        "held",
        "kept",
        "account_id",
        "workspace_name",
        "place_label",
        "display_name",
    }
    assert preview["account_id"] == str(person.account_id)
    assert preview["workspace_name"] == (
        person.workspace_name if workspace_name is None else workspace_name
    )
    assert preview["place_label"] == place_label
    assert preview["display_name"] == person.display_name


async def test_deleting_needs_the_name_and_the_setting(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        async with rig.factory.begin() as db:
            tenant = await tenants.get_tenant(db, ws.tenant_id)
            assert tenant is not None
            await enable_all_providers(db, tenant=tenant)

        preview = (await client.get("/api/profile/delete")).json()
        _assert_preview_identity(preview, ws.person, f"{tenant.platform.title()} server")
        assert preview["enabled"] is True
        assert preview["held"] == ["1 linked account", "1 web app profile"]
        assert preview["kept"] == []

        primary = PROVIDER_LABELS[MANAGED_AGENTS.provider]
        other = PROVIDER_LABELS[PERSISTENT_WORKSPACE.provider]
        model = BACKEND_NAMES[INLINE_REUSE.provider]
        company = PROVIDER_LABELS[INLINE_REUSE.provider]
        assert preview["scope"] == [
            "This deletes Daimon's records about you and tries to delete your conversations stored "
            f"at {primary}. It tries the same at {other}. {model} conversations stay with "
            f"{company} for its own retention period.",
            "Shared agents and their memory stay, and other people may keep using them.",
        ]
        wrong = await client.post(
            "/api/profile/delete", json={"confirm": "wrong", "account_id": preview["account_id"]}
        )
        assert wrong.status_code == 422, wrong.text
        assert wrong.json() == {"detail": "Type your name exactly to confirm."}
        assert "X-Daimon-Error" not in wrong.headers
        stale = await client.post(
            "/api/profile/delete", json={"confirm": "wrong", "account_id": str(uuid.uuid4())}
        )
        assert stale.status_code == 403, stale.text
        assert stale.json() == {"detail": "That isn't here any more."}
        assert stale.headers["X-Daimon-Error"] == "stale_delete_preview"
    async with rig.open(delete_enabled=False) as (client, ws):
        preview = (await client.get("/api/profile/delete")).json()
        async with rig.factory() as db:
            tenant = await tenants.get_tenant(db, ws.tenant_id)
        assert tenant is not None
        _assert_preview_identity(preview, ws.person, f"{tenant.platform.title()} server")
        assert preview["enabled"] is False
        for account_id in (preview["account_id"], str(uuid.uuid4())):
            paused = await client.post(
                "/api/profile/delete",
                json={"confirm": ws.person.display_name, "account_id": account_id},
            )
            assert paused.status_code == 403, paused.text
            assert paused.json() == {"detail": "Deleting your data is paused. Ask an admin."}
            assert "X-Daimon-Error" not in paused.headers
            assert "set-cookie" not in paused.headers


@pytest.mark.parametrize("visitor", [False, True], ids=["member", "visitor"])
async def test_deleting_removes_the_person_and_ends_the_session(rig: Rig, visitor: bool) -> None:
    async with rig.open(visitor=visitor) as (client, ws):
        token = client.cookies[_SESSION]
        preview = (await client.get("/api/profile/delete")).json()
        async with rig.factory() as db:
            tenant = await tenants.get_tenant(db, ws.tenant_id)
        assert tenant is not None
        _assert_preview_identity(preview, ws.person, f"{tenant.platform.title()} server")
        confirm = f" {ws.person.display_name.lower()} "
        done = await client.post(
            "/api/profile/delete", json={"confirm": confirm, "account_id": preview["account_id"]}
        )
        assert done.status_code == 200, done.text
        assert done.json() == {"ok": True}
        assert done.headers["set-cookie"].startswith(f"{_SESSION}=")
        assert "max-age=0" in done.headers["set-cookie"].lower()
        assert _SESSION not in client.cookies
        async with rig.factory() as db:
            gone = await web_people.get_people(db, person_ids=[ws.person.id])
        assert gone == [], "the person's web row is erased"
        client.cookies.set(_SESSION, token, domain="web.example.com")
        assert (await client.get("/api/profile")).status_code == 401


async def test_web_delete_rejects_another_tabs_workspace_switch(
    db_clean: None, db_committing_engine: AsyncEngine, web_client: WebClientFactory
) -> None:
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with factory.begin() as db:
        one = await make_tenant(db, workspace_id="g1")
        two = await make_tenant(db, workspace_id="g2")

    async with web_client(
        sessionmaker=factory,
        provider=fake_discord({"id": "u1", "username": "user-1"}, [("g1", "One"), ("g2", "Two")]),
        settings=discord_settings(privacy={"delete_enabled": True}),
    ) as client:
        assert (await sign_in(client)).status_code == 303
        token = client.cookies[_SESSION]
        current = (await client.get("/api/me")).json()["workspace"]["id"]
        first, second = (one, two) if current == str(one.id) else (two, one)
        async with factory.begin() as db:
            (reviewed,) = await web_people.list_people(db, tenant_id=first.id)
            (selected,) = await web_people.list_people(db, tenant_id=second.id)
            assert reviewed.account_id != selected.account_id
            assert reviewed.display_name == selected.display_name == "user-1"
            people = (reviewed, selected)
            links = [await web_identities.list_for_person(db, person_id=p.id) for p in people]
            assert all(links), "both people have a sign-in"
            before = await web_sessions.get_live_session_with_person(
                db, token_sha256=token_sha256(token), now=datetime.now(UTC)
            )
            assert before is not None and before[1].id == reviewed.id
            work = await erasure_work.ensure_work(
                db,
                account_id=reviewed.account_id,
                workspace=f"{first.platform}:{first.external_id}",
                server="records",
                issuer="daimon",
                origin="https://records.example:443",
            )
        threads = [
            (await new_thread(factory, Workspace(p.tenant_id, p), "saved message"))[0]
            for p in people
        ]

        preview = (await client.get("/api/profile/delete")).json()
        _assert_preview_identity(preview, reviewed, f"{first.platform.title()} server")
        assert reviewed.workspace_name != selected.workspace_name
        assert preview["held"] == ["1 linked account", "1 web app profile"]
        assert preview["kept"] == []
        switched = await client.post(
            "/api/workspaces/switch", json={"id": str(second.id)}, headers=_OWN
        )
        assert switched.status_code == 200, switched.text
        assert (await client.get("/api/me")).json()["workspace"]["id"] == str(second.id)
        stale = await client.post(
            "/api/profile/delete",
            json={"confirm": "user-1", "account_id": preview["account_id"]},
            headers=_OWN,
        )
        assert stale.status_code == 403
        assert stale.json() == {"detail": "That isn't here any more."}
        assert stale.headers["X-Daimon-Error"] == "stale_delete_preview"
        assert "set-cookie" not in stale.headers
        assert client.cookies[_SESSION] == token
        me = await client.get("/api/me")
        assert me.status_code == 200, me.text
        assert me.json()["workspace"]["id"] == str(second.id)
        assert (await client.get("/api/profile")).status_code == 200

        async with factory() as db:
            after = await web_sessions.get_live_session_with_person(
                db, token_sha256=token_sha256(token), now=datetime.now(UTC)
            )
            assert after is not None and after[0].id == before[0].id and after[1].id == selected.id
            for person, sign_ins, thread in zip(people, links, threads, strict=True):
                assert await accounts.account_exists(db, account_id=person.account_id)
                assert await web_people.get_people(db, person_ids=[person.id])
                assert await web_identities.list_for_person(db, person_id=person.id) == sign_ins
                assert [
                    m.content for m in await web_chat.list_messages(db, thread_id=thread.id)
                ] == ["saved message"]
                assert (
                    await privacy_session_deletes.get_work(db, account_id=person.account_id) is None
                )
            assert await erasure_work.for_account(db, account_id=reviewed.account_id) == (work,)
            assert await erasure_work.for_account(db, account_id=selected.account_id) == ()

        fresh = (await client.get("/api/profile/delete")).json()
        _assert_preview_identity(fresh, selected, f"{second.platform.title()} server")
        assert fresh["workspace_name"] != preview["workspace_name"]
        assert fresh["display_name"] == preview["display_name"] == "user-1"
        assert fresh["held"] == preview["held"] == ["1 linked account", "1 web app profile"]
        assert fresh["kept"] == preview["kept"] == []
        done = await client.post(
            "/api/profile/delete",
            json={"confirm": " user-1 ", "account_id": fresh["account_id"]},
            headers=_OWN,
        )
        assert done.status_code == 200, done.text
        assert done.json() == {"ok": True}
        assert done.headers["set-cookie"].startswith(f"{_SESSION}=")
        assert "max-age=0" in done.headers["set-cookie"].lower()
        assert _SESSION not in client.cookies
        async with factory() as db:
            assert await accounts.account_exists(db, account_id=reviewed.account_id)
            assert not await accounts.account_exists(db, account_id=selected.account_id)
            survivors = await web_people.get_people(db, person_ids=[reviewed.id, selected.id])
            assert [person.id for person in survivors] == [reviewed.id]
            assert await web_identities.list_for_person(db, person_id=reviewed.id) == links[0]
            assert await web_chat.list_messages(db, thread_id=threads[0].id)
            assert not await web_chat.list_messages(db, thread_id=threads[1].id)
        client.cookies.set(_SESSION, token, domain="web.example.com")
        assert (await client.get("/api/me")).status_code == 401


async def test_web_delete_rejects_missing_malformed_and_unowned_preview_ids(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        other = await funded_workspace(rig.factory)
        name = ws.person.display_name
        token = client.cookies[_SESSION]
        for body in (
            {"confirm": name},
            {"confirm": name, "account_id": None},
            {"confirm": name, "account_id": ""},
            {"confirm": name, "account_id": "invalid"},
        ):
            refused = await client.post("/api/profile/delete", json=body)
            assert refused.status_code == 422, refused.text
            assert refused.json() == {
                "detail": (
                    "This page is out of date. Nothing was deleted. Reload the page and try again."
                )
            }
            assert "X-Daimon-Error" not in refused.headers
            assert "set-cookie" not in refused.headers
        for account_id in (other.person.account_id, uuid.uuid4()):
            refused = await client.post(
                "/api/profile/delete", json={"confirm": name, "account_id": str(account_id)}
            )
            assert refused.status_code == 403, refused.text
            assert refused.json() == {"detail": "That isn't here any more."}
            assert refused.headers["X-Daimon-Error"] == "stale_delete_preview"
            assert "set-cookie" not in refused.headers
        assert client.cookies[_SESSION] == token
        async with rig.factory() as db:
            assert await accounts.account_exists(db, account_id=ws.person.account_id)
            assert await accounts.account_exists(db, account_id=other.person.account_id)


async def test_web_delete_rejects_same_person_relinked_after_preview(rig: Rig) -> None:
    async with rig.open() as (client, ws):
        token = client.cookies[_SESSION]
        preview = (await client.get("/api/profile/delete")).json()
        assert preview["account_id"] == str(ws.person.account_id)
        async with rig.factory.begin() as db:
            tenant = await tenants.get_tenant(db, ws.tenant_id)
            assert tenant is not None
            _assert_preview_identity(preview, ws.person, f"{tenant.platform.title()} server")
            account = await make_account(db, tenant=tenant)
            await make_platform_principal(
                db, tenant=tenant, platform=tenant.platform, account=account, external_id="user-2"
            )
        linked = await link_web_identity(
            rig.factory,
            person=ws.person,
            identity=VerifiedIdentity(
                provider=next(
                    key for key, platform in PLATFORM_OF.items() if platform == tenant.platform
                ),
                subject="user-2",
                display_name=ws.person.display_name,
                workspaces=((tenant.external_id, ws.person.workspace_name),),
            ),
            now=datetime.now(UTC),
        )
        assert (linked.id, linked.tenant_id, linked.display_name) == (
            ws.person.id,
            ws.tenant_id,
            ws.person.display_name,
        )
        assert linked.account_id == account.id
        refused = await client.post(
            "/api/profile/delete",
            json={"confirm": linked.display_name, "account_id": preview["account_id"]},
        )
        assert refused.status_code == 403, refused.text
        assert refused.json() == {"detail": "That isn't here any more."}
        assert refused.headers["X-Daimon-Error"] == "stale_delete_preview"
        assert "set-cookie" not in refused.headers
        assert client.cookies[_SESSION] == token
        fresh = (await client.get("/api/profile/delete")).json()
        _assert_preview_identity(fresh, linked, f"{tenant.platform.title()} server")
        assert fresh["account_id"] == str(account.id)
        assert fresh["account_id"] != preview["account_id"]
        async with rig.factory() as db:
            assert await accounts.account_exists(db, account_id=ws.person.account_id)
            assert await accounts.account_exists(db, account_id=account.id)


@pytest.mark.parametrize(
    ("platform", "expected"),
    [
        (p, f"{WORDS[p].label} {noun}")
        for p, noun in zip(CHAT_PLATFORMS, ("server", "workspace", "organisation"), strict=True)
    ]
    + [("web", "web app"), ("cli", "web app")],
)
async def test_delete_preview_names_the_place(rig: Rig, platform: Platform, expected: str) -> None:
    async with rig.factory.begin() as db:
        tenant = await make_tenant(db, platform=platform)
        person = await make_web_person(db, tenant=tenant, display_name="user-1")
    token = await signed_in(rig.factory, person)
    async with rig.web_client(web_settings(), sessionmaker=rig.factory) as client:
        client.cookies.set(_SESSION, token, domain="web.example.com")
        response = await client.get("/api/profile/delete")
        assert response.status_code == 200, response.text
        _assert_preview_identity(response.json(), person, expected)


_PLACE_CASES = json.loads(
    (
        Path(__file__).resolve().parents[4] / "web/src/mock/fixtures/delete-place-names.json"
    ).read_text(encoding="utf-8")
)


@pytest.mark.parametrize(
    ("arrangement", "name_a", "name_b", "expected_a", "expected_b"),
    _PLACE_CASES,
)
async def test_delete_preview_distinguishes_repeated_and_empty_names(
    rig: Rig,
    arrangement: str,
    name_a: str,
    name_b: str,
    expected_a: str,
    expected_b: str,
) -> None:
    p, q = CHAT_PLATFORMS[:2]
    choices: dict[str, tuple[Platform, Platform]] = {
        "same": (p, p),
        "different": (p, q),
        "web": ("web", "cli"),
    }
    platform_a, platform_b = choices[arrangement]
    labels = {
        p: f"{WORDS[p].label} server",
        q: f"{WORDS[q].label} workspace",
        "web": "web app",
        "cli": "web app",
    }

    async with rig.factory.begin() as db:
        first = await make_tenant(
            db,
            platform=platform_a,
            id=uuid.UUID("11111111-0000-4000-8000-000000000001"),
        )
        second = await make_tenant(
            db,
            platform=platform_b,
            id=uuid.UUID("22222222-0000-4000-8000-000000000002"),
        )
        people: list[WebPersonRow] = []
        for tenant, name in ((first, name_a), (second, name_b)):
            account = await make_account(db, tenant=tenant)
            people.append(
                await web_people.upsert_member(
                    db,
                    tenant_id=tenant.id,
                    account_id=account.id,
                    display_name="user-1",
                    workspace_name=name,
                    email=None,
                    new_person_id=uuid.uuid4(),
                )
            )
        account_b = account
        a, b = people
        assert a.account_id != b.account_id

    token = await signed_in(rig.factory, a)
    async with rig.factory.begin() as db:
        live = await web_sessions.get_live_session_with_person(
            db, token_sha256=token_sha256(token), now=datetime.now(UTC)
        )
        assert live is not None
        await web_sessions.add_people(db, session_id=live[0].id, people=[b])

    async with rig.web_client(web_settings(), sessionmaker=rig.factory) as client:
        client.cookies.set(_SESSION, token, domain="web.example.com")
        client.headers.update(_OWN)
        for person, platform, expected in (
            (a, platform_a, expected_a),
            (b, platform_b, expected_b),
            (a, platform_a, expected_a),
        ):
            switched = await client.post(
                "/api/workspaces/switch", json={"id": str(person.tenant_id)}
            )
            assert switched.status_code == 200, switched.text
            response = await client.get("/api/profile/delete")
            assert response.status_code == 200, response.text
            _assert_preview_identity(
                response.json(),
                person,
                labels[platform],
                workspace_name=expected,
            )

        if arrangement == "same" and name_a == name_b == "North":
            async with rig.factory.begin() as db:
                await make_platform_principal(
                    db,
                    tenant=second,
                    platform=p,
                    account=account_b,
                    external_id="user-1",
                )
                await workspace_members.replace_members(
                    db,
                    tenant_id=second.id,
                    members={"user-2": False},
                    workspace_name=name_b,
                    now=datetime.now(UTC),
                )
            response = await client.get("/api/profile/delete")
            assert response.status_code == 200, response.text
            _assert_preview_identity(response.json(), a, labels[p], workspace_name="North")


_PERSONAL_KEYS = "/api/profile/personal-keys"
_PERSONAL_NOW = datetime(2026, 1, 1, 0, 0, 0, 900000, tzinfo=UTC)
_PERSONAL_SECRET = "test-signing-material-for-personal-keys"
_PERSONAL_WALL_TIME = ContextVar("personal_wall_time", default=_PERSONAL_NOW)


@pytest.fixture
async def personal_web(db_clean, db_committing_engine, web_client, monkeypatch, request):
    from secrets import token_urlsafe

    from daimon.adapters.web import profile
    from daimon.core.evals.eval_tenant import EVAL_TENANT_ID
    from daimon.core.stores import web_sessions, workspace_members
    from daimon.core.web_admin import token_sha256
    from daimon.testing.factories import (
        make_account,
        make_platform_principal,
        make_tenant,
        make_web_person,
    )
    from sqlalchemy import event

    from . import conftest

    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    cookie = token_urlsafe()
    variant = getattr(request, "param", "discord")
    platform = "discord" if variant == "evaluation" else variant
    async with factory.begin() as db:
        tenant = await make_tenant(
            db,
            workspace_id="123",
            platform=platform,
            id=EVAL_TENANT_ID if variant == "evaluation" else None,
        )
        account = await make_account(db, tenant=tenant)
        principal = await make_platform_principal(
            db, tenant=tenant, account=account, platform=platform, external_id="1001"
        )
        person = await make_web_person(db, tenant=tenant, account=account)
        await workspace_members.replace_members(
            db,
            tenant_id=tenant.id,
            members={"1001": False},
            workspace_name="Example",
            now=_PERSONAL_NOW,
        )
        await web_identities.link_identity(
            db,
            tenant_id=tenant.id,
            person_id=person.id,
            provider="discord",
            issuer="",
            subject="1001",
            label="example",
            groups=(),
        )
        session = await web_sessions.create_session(
            db,
            token_sha256=token_sha256(cookie),
            provider="discord",
            issuer="",
            subject="1001",
            people=[person],
            ttl=timedelta(days=7),
            now=_PERSONAL_NOW,
        )

    real_create_app = conftest.create_app

    def create_app(runtime):
        app = real_create_app(runtime)
        assert all(not route.path.startswith(_PERSONAL_KEYS) for route in app.router.routes)
        catch_all = next(route for route in app.router.routes if route.path == "/{path:path}")
        app.router.routes.remove(catch_all)
        app.include_router(profile.personal_keys_router(runtime))
        app.router.routes.append(catch_all)
        return app

    monkeypatch.setattr(conftest, "create_app", create_app)
    now = [_PERSONAL_NOW]

    def database_clock(conn, cursor, statement, parameters, context, executemany):
        return statement.replace(
            "clock_timestamp()", f"TIMESTAMPTZ '{now[0].isoformat()}'"
        ), parameters

    engine = db_committing_engine.sync_engine
    event.listen(engine, "before_cursor_execute", database_clock, retval=True)
    settings = Settings(
        _env_file=None,
        database={"url": "postgresql+asyncpg://u:p@h/db"},
        mcp={"jwt_secret": _PERSONAL_SECRET, "public_url": "https://app.example/prefix/mcp"},
    )
    assert settings.web is None
    try:
        async with web_client(
            web_settings(session_ttl_days=1),
            sessionmaker=factory,
            settings=settings,
            now=_PERSONAL_WALL_TIME.get,
        ) as client:
            client.cookies.set("__Host-daimon_web", cookie, domain="web.example.com")
            client.headers.update(_OWN)
            yield client, factory, person, principal, session, settings, now
    finally:
        event.remove(engine, "before_cursor_execute", database_clock)


@pytest.mark.parametrize("role", ["user", "admin"])
async def test_personal_read_key_is_issued_only_to_the_verified_account(personal_web, role):
    import jwt as pyjwt
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role
    from sqlalchemy import text

    client, factory, person, principal, _, _, _ = personal_web
    async with factory.begin() as db:
        await set_role(db, person.account_id, Role(role))
    response = await client.post(_PERSONAL_KEYS)
    assert response.status_code == 201
    body = response.json()
    jti = uuid.UUID(body["id"])
    assert body["id"] == str(jti)
    assert body["created_at"] == "2026-01-01T00:00:00+00:00"
    assert body["expires_at"] == "2026-01-31T00:00:00+00:00"
    assert pyjwt.decode(
        body["token"],
        _PERSONAL_SECRET,
        algorithms=["HS256"],
        options={"verify_exp": False},
        audience="https://app.example/prefix/personal/discord/mcp-identity/123",
    ) == {
        "sub": f"urn:daimon:personal:{person.account_id}:{person.id}:{principal.id}:1001",
        "jti": str(jti),
        "iat": 1767225600,
        "exp": 1769817600,
        "kind": "personal_read",
        "aud": "https://app.example/prefix/personal/discord/mcp-identity/123",
    }
    async with factory() as db:
        rows = (
            await db.execute(
                text(
                    "SELECT jti, tenant_id, account_id, kind, purpose, label, scopes, created_at, expires_at, "
                    "issued_usd, skill_bytes_read, skill_calls, agent_id, platform, channel_id, surface, "
                    "client, revoked_at, max_issued_usd, renewal_root, eval_item_id FROM mcp_tokens"
                )
            )
        ).all()
        audits = (
            await db.execute(text("SELECT actor_account_id, action, target, detail FROM web_audit"))
        ).all()
    assert rows == [
        (
            jti,
            person.tenant_id,
            person.account_id,
            "cli",
            "internal",
            "company-data-read",
            [],
            datetime(2026, 1, 1, tzinfo=UTC),
            datetime(2026, 1, 31, tzinfo=UTC),
            0,
            0,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
    ]
    assert audits == [(person.account_id, "Created a company-data key", "Profile", None)]


@pytest.mark.parametrize(
    ("case", "status", "detail"),
    [
        ("no-cookie", 401, "Sign in to continue."),
        ("bearer", 401, "Sign in to continue."),
        ("origin", 403, "Cross-site request refused."),
        ("header", 403, "Missing request header."),
        ("query", 400, "This request doesn’t take any options."),
        ("empty-object", 400, "This request doesn’t take any options."),
        ("duration", 400, "This request doesn’t take any options."),
        ("visitor", 403, "You don’t have access to company data in this workspace."),
        ("suspended", 403, "This account is suspended."),
        (
            "no-principal",
            403,
            "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
        ),
        ("no-sync", 403, "You don’t have access to company data in this workspace."),
        ("no-member", 403, "You're no longer in this workspace."),
        ("no-secret", 503, "The company-data connection isn’t ready. Try again later."),
        ("short-secret", 503, "The company-data connection isn’t ready. Try again later."),
        ("no-root", 503, "The company-data connection isn’t ready. Try again later."),
    ],
)
async def test_personal_key_creation_refusals_leave_no_key_or_audit(
    personal_web, case, status, detail
):
    from pydantic import SecretStr
    from sqlalchemy import text

    client, factory, person, _, _, settings, _ = personal_web
    url = _PERSONAL_KEYS
    body = b""
    if case in {"no-cookie", "bearer"}:
        client.cookies.clear()
    if case == "bearer":
        client.headers["Authorization"] = "Bearer example"
    if case == "origin":
        client.headers["Origin"] = "https://other.example"
    if case == "header":
        del client.headers["X-Daimon-Web"]
    if case == "query":
        url += "?account_id=example"
    if case == "empty-object":
        body = b"{}"
    if case == "duration":
        body = b'{"duration":90}'
    if case in {"no-secret", "short-secret"}:
        settings.mcp.jwt_secret = None if case == "no-secret" else SecretStr("x" * 31)
    if case == "no-root":
        settings.mcp.public_url = None
    updates = {
        "visitor": ("UPDATE web_people SET kind = 'visitor'", "DELETE FROM platform_principals"),
        "suspended": ("UPDATE web_people SET status = 'suspended'",),
        "no-principal": ("DELETE FROM platform_principals",),
        "no-sync": ("DELETE FROM workspace_member_syncs",),
        "no-member": ("DELETE FROM workspace_members",),
    }
    async with factory.begin() as db:
        for statement in updates.get(case, ()):
            await db.execute(text(statement))
    response = await client.post(url, content=body)
    assert (response.status_code, response.json()) == (status, {"detail": detail})
    if case not in {"origin", "header"}:
        assert response.headers["cache-control"] == "no-store"
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 0
        assert await db.scalar(text("SELECT count(*) FROM web_audit")) == 0


@pytest.mark.parametrize("method", ["POST", "GET", "DELETE"])
@pytest.mark.parametrize("earlier", ["runtime", "stored"])
@pytest.mark.parametrize(("offset", "status"), [(-1, None), (0, 401), (1, 401)])
async def test_personal_key_uses_the_runtime_session_lifetime(
    personal_web, method, earlier, offset, status
):
    from sqlalchemy import text

    client, factory, _, _, session, _, now = personal_web
    issued = await client.post(_PERSONAL_KEYS)
    assert issued.status_code == 201
    limit = session.created_at + (
        timedelta(days=1) if earlier == "runtime" else timedelta(hours=12)
    )
    if earlier == "stored":
        async with factory.begin() as db:
            await db.execute(text("UPDATE web_sessions SET expires_at = :at"), {"at": limit})
    now[0] = limit + timedelta(microseconds=offset)
    url = _PERSONAL_KEYS
    if method == "DELETE":
        url += f"/{issued.json()['id']}"
    response = await client.request(method, url)
    if status is not None:
        assert (response.status_code, response.json()) == (401, {"detail": "Sign in to continue."})
        async with factory() as db:
            assert (
                await db.scalar(text("SELECT count(*) FROM mcp_tokens WHERE revoked_at IS NULL"))
                == 1
            )
    else:
        assert response.status_code == (201 if method == "POST" else 200)


async def test_personal_key_is_never_logged_or_returned_by_listing(personal_web, caplog):
    import structlog
    from daimon.adapters.web.profile import IssuedPersonalKeyOut
    from daimon.core.mcp_auth import verify_personal_read_key
    from daimon.core.stores.identity import delete_for_principal
    from daimon.core.stores.security_audit import list_events
    from sqlalchemy import text

    client, factory, person, principal, _, settings, _ = personal_web
    with structlog.testing.capture_logs() as logs:
        issued = [await client.post(_PERSONAL_KEYS) for _ in range(2)]
        bodies = [reply.json() for reply in issued]
        assert [reply.status_code for reply in issued] == [201, 201]
        for reply, body in zip(issued, bodies, strict=True):
            assert set(body) == {"id", "created_at", "expires_at", "token"}
            assert reply.headers["Cache-Control"] == "no-store"
            assert body["token"] not in repr(IssuedPersonalKeyOut.model_validate(body))
        assert bodies[0]["id"] != bodies[1]["id"]
        inventory = await client.get(_PERSONAL_KEYS)
        assert inventory.headers["Cache-Control"] == "no-store"
        assert inventory.json() == sorted(
            [{k: v for k, v in body.items() if k != "token"} for body in bodies],
            key=lambda row: row["id"],
        )
        path = f"{_PERSONAL_KEYS}/{bodies[0]['id']}"
        revokes = await asyncio.gather(client.delete(path), client.delete(path))
        assert sorted(reply.status_code for reply in revokes) == [200, 404]
        assert {reply.status_code: reply.json() for reply in revokes} == {
            200: {"ok": True},
            404: {"detail": "That isn't here any more."},
        }
        assert all(reply.headers["Cache-Control"] == "no-store" for reply in revokes)
        async with factory() as db:
            assert (
                await verify_personal_read_key(db, settings=settings, token=bodies[0]["token"])
                is None
            )
            assert (
                await verify_personal_read_key(db, settings=settings, token=bodies[1]["token"])
                is not None
            )
            audits = (await db.execute(text("SELECT action, target, detail FROM web_audit"))).all()
            security = await list_events(db, tenant_id=person.tenant_id)
        assert sorted(audits) == [
            ("Created a company-data key", "Profile", None),
            ("Created a company-data key", "Profile", None),
            ("Revoked a company-data key", "Profile", None),
        ]
        async with factory.begin() as db:
            await delete_for_principal(db, principal_id=principal.id, kind="platform")
        settings.mcp.jwt_secret = None
        remaining = await client.get(_PERSONAL_KEYS)
        assert remaining.json() == [
            inventory_item
            for inventory_item in inventory.json()
            if inventory_item["id"] == bodies[1]["id"]
        ]
        last = await client.delete(f"{_PERSONAL_KEYS}/{bodies[1]['id']}")
        assert last.json() == {"ok": True}
    captured = repr(logs) + caplog.text + repr(audits) + repr(security)
    captured += inventory.text + remaining.text + "".join(reply.text for reply in (*revokes, last))
    for body in bodies:
        assert body["token"] not in captured
        assert body["token"].split(".")[1] not in captured


@pytest.mark.parametrize(
    "target",
    [
        "wrong-account",
        "wrong-tenant",
        "foreign",
        "coding",
        "cli",
        "billing",
        "unknown",
        "malformed",
        "revoked",
    ],
)
async def test_personal_revoke_is_scoped_to_the_owner_and_reserved_pair(personal_web, target):
    from daimon.testing.factories import make_account, make_tenant

    client, factory, person, _, _, _, _ = personal_web
    jti = uuid.uuid4()
    async with factory.begin() as db:
        other_team = await make_tenant(db, workspace_id="456")
        cross_team = await make_account(db, tenant=other_team)
        from daimon.core.stores.tenants import get_tenant

        tenant = await get_tenant(db, person.tenant_id)
        assert tenant is not None
        same_team = await make_account(db, tenant=tenant)
        if target not in {"unknown", "malformed"}:
            account_id = {"wrong-account": same_team.id, "foreign": cross_team.id}.get(
                target, person.account_id
            )
            tenant_id = other_team.id if target in {"wrong-tenant", "foreign"} else person.tenant_id
            kind = "agent" if target == "coding" else "cli"
            purpose = {"coding": "coding", "cli": None, "billing": None}.get(target, "internal")
            label = "billing-panel" if target == "billing" else "company-data-read"
            await mcp_tokens.create_mcp_token_row(
                db,
                jti=jti,
                account_id=account_id,
                tenant_id=tenant_id,
                kind=kind,
                purpose=purpose,
                label=label,
                agent_id=str(uuid.uuid4()) if kind == "agent" else None,
                created_at=_PERSONAL_NOW,
                expires_at=_PERSONAL_NOW + timedelta(days=30),
            )
            if target == "revoked":
                await mcp_tokens.revoke_mcp_token(db, jti=jti, now=_PERSONAL_NOW)
        before = await mcp_tokens.get_mcp_token(db, jti=jti)
    response = await client.delete(
        f"{_PERSONAL_KEYS}/{'invalid' if target == 'malformed' else jti}"
    )
    assert (response.status_code, response.json()) == (404, {"detail": "That isn't here any more."})
    async with factory() as db:
        assert await mcp_tokens.get_mcp_token(db, jti=jti) == before


@pytest.mark.parametrize(
    ("method", "change", "when"),
    [
        ("POST", "ended", "before-discovery"),
        ("POST", "ended", "before-browser"),
        ("POST", "switch", "before-discovery"),
        ("POST", "switch", "before-browser"),
        ("POST", "relink", "before-discovery"),
        ("POST", "relink", "before-browser"),
        ("POST", "different-person", "before-discovery"),
        ("POST", "suspended", "before-discovery"),
        ("POST", "suspended", "before-browser"),
        ("POST", "archived", "before-discovery"),
        ("POST", "purged", "before-fence"),
        ("POST", "tenant-gone", "before-discovery"),
        ("POST", "tenant-gone", "before-tenant"),
        ("POST", "suspended-no-principal", "before-discovery"),
        ("POST", "suspended-no-signer", "before-discovery"),
        ("POST", "suspended-no-member", "before-browser"),
        ("POST", "ended-no-sync", "before-discovery"),
        ("GET", "ended", "before-browser"),
        ("GET", "suspended", "before-browser"),
        ("DELETE", "ended", "before-browser"),
        ("DELETE", "suspended", "before-browser"),
        ("DELETE-invalid", "ended", "before-browser"),
        ("DELETE-invalid", "suspended", "before-browser"),
    ],
)
async def test_personal_key_rechecks_the_browser_after_the_dependency(
    personal_web, monkeypatch, method, change, when
):
    from daimon.core import personal_keys
    from daimon.core.purge import purge_account
    from daimon.core.stores.domain import PersonalKeyOwner
    from daimon.testing.factories import make_account, make_tenant, make_web_person
    from sqlalchemy import text

    client, factory, person, _, web_session, settings, _ = personal_web
    jti = None
    if method.startswith("DELETE"):
        issued = await client.post(_PERSONAL_KEYS)
        assert issued.status_code == 201
        jti = uuid.UUID(issued.json()["id"])
    if change == "suspended-no-signer":
        settings.mcp.jwt_secret = None

    async def commit_change():
        if change == "purged":
            await purge_account(sm=factory, account_id=person.account_id)
            return
        async with factory.begin() as db:
            if change.startswith("ended"):
                await db.execute(text("DELETE FROM web_sessions"))
            if change == "ended-no-sync":
                await db.execute(text("DELETE FROM workspace_member_syncs"))
            if change.startswith("suspended"):
                await db.execute(text("UPDATE web_people SET status = 'suspended'"))
            if change == "suspended-no-member":
                await db.execute(text("DELETE FROM workspace_members"))
            if change == "suspended-no-principal":
                await db.execute(text("DELETE FROM platform_principals"))
            if change == "archived":
                await db.execute(
                    text("UPDATE tenants SET archived_at = :now"), {"now": _PERSONAL_NOW}
                )
            if change == "tenant-gone":
                await db.execute(text("DELETE FROM platform_principals"))
                await db.execute(text("DELETE FROM tenants"))
            if change == "relink":
                tenant = await make_tenant(db, workspace_id="456")
                alternate = await make_account(db, tenant=tenant)
                await db.execute(
                    text("UPDATE web_people SET account_id = :id"), {"id": alternate.id}
                )
            if change == "switch":
                tenant = await make_tenant(db, workspace_id="456")
                alternate = await make_web_person(db, tenant=tenant)
                await db.execute(
                    text(
                        "UPDATE web_sessions SET tenant_id = :tenant, current_person_id = :person WHERE id = :id"
                    ),
                    {"tenant": tenant.id, "person": alternate.id, "id": web_session.id},
                )

    target = {
        "before-fence": "fence_writers",
        "before-discovery": "personal_key_owner",
        "before-tenant": "lock_execution_tenant",
        "before-browser": "lock_current_person",
    }[when]
    actual = getattr(personal_keys, target)
    changed = False

    async def after_dependency(*args, **kwargs):
        nonlocal changed
        if not changed:
            changed = True
            await commit_change()
        result = await actual(*args, **kwargs)
        if change == "different-person" and isinstance(result, PersonalKeyOwner):
            return result.model_copy(update={"person_id": uuid.uuid4()})
        return result

    monkeypatch.setattr(personal_keys, target, after_dependency)
    url = _PERSONAL_KEYS
    if method.startswith("DELETE"):
        url += f"/{'invalid' if method == 'DELETE-invalid' else jti}"
        method = "DELETE"
    response = await client.request(method, url)
    assert changed
    if change.startswith("suspended"):
        expected = (403, {"detail": "This account is suspended."})
    elif change == "archived":
        expected = (403, {"detail": "You don’t have access to company data in this workspace."})
    else:
        expected = (401, {"detail": "Sign in to continue."})
    assert (response.status_code, response.json()) == expected
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == (1 if jti else 0)
        if jti is not None:
            row = await mcp_tokens.get_mcp_token(db, jti=jti)
            assert row is not None and row.revoked_at is None
        assert await db.scalar(
            text("SELECT count(*) FROM web_audit WHERE action = 'Created a company-data key'")
        ) == (1 if jti else 0)
        assert (
            await db.scalar(
                text("SELECT count(*) FROM web_audit WHERE action = 'Revoked a company-data key'")
            )
            == 0
        )


async def _wait_for_database_block(factory, *, waiter, blocker):
    from sqlalchemy import text

    async with factory() as observer:
        async with asyncio.timeout(2):
            while not await observer.scalar(
                text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
                {"blocker": blocker, "waiter": waiter},
            ):
                pass


@pytest.mark.parametrize("first", ["visit", "issue", "login"])
async def test_personal_key_lock_order_matches_web_and_revocation_writers(
    personal_web, monkeypatch, first
):
    from daimon.core import personal_keys, web_login
    from daimon.core.stores import web_logins, web_sessions, workspace_members
    from daimon.core.web_identity import VerifiedIdentity
    from daimon.testing.factories import make_tenant
    from sqlalchemy import text

    client, factory, person, _, web_session, _, _ = personal_web
    entered = asyncio.Event()
    queued = asyncio.Event()
    release = asyncio.Event()
    backends = {}
    check_browser = personal_keys.lock_current_person
    save_person = web_people.update_person
    touch = web_sessions.touch
    attach = web_logins.attach_session

    async def pause(db):
        backends["first"] = await db.scalar(text("SELECT pg_backend_pid()"))
        entered.set()
        await release.wait()

    async def observe(db):
        backends["second"] = await db.scalar(text("SELECT pg_backend_pid()"))
        queued.set()

    async def checking(db, **kwargs):
        if first != "issue":
            await observe(db)
        outcome = await check_browser(db, **kwargs)
        if first == "issue":
            await pause(db)
        return outcome

    async def visiting(db, **kwargs):
        await pause(db)
        return await save_person(db, **kwargs)

    async def touching(db, **kwargs):
        await observe(db)
        await touch(db, **kwargs)

    async def attaching(db, **kwargs):
        await attach(db, **kwargs)
        await pause(db)

    async def visit():
        reset = _PERSONAL_WALL_TIME.set(_PERSONAL_NOW + timedelta(minutes=1))
        try:
            return await client.get("/api/profile")
        finally:
            _PERSONAL_WALL_TIME.reset(reset)

    monkeypatch.setattr(personal_keys, "lock_current_person", checking)
    if first == "visit":
        monkeypatch.setattr(web_people, "update_person", visiting)
        earlier = visit()
        later = client.post(_PERSONAL_KEYS)
    elif first == "issue":
        monkeypatch.setattr(web_sessions, "touch", touching)
        earlier = client.post(_PERSONAL_KEYS)
        later = visit()
    else:
        async with factory.begin() as db:
            await db.execute(text("UPDATE web_sessions SET provider = 'invite'"))
            tenant = await make_tenant(db, workspace_id="456")
            await workspace_members.replace_members(
                db,
                tenant_id=tenant.id,
                members={"2001": False},
                workspace_name="Example",
                now=_PERSONAL_NOW,
            )
        monkeypatch.setattr(web_logins, "attach_session", attaching)
        earlier = web_login.connect_account(
            factory,
            web_session=web_session.model_copy(update={"provider": "invite"}),
            person=person,
            identity=VerifiedIdentity(
                provider="discord",
                subject="2001",
                display_name="Example",
                workspaces=(("456", "Example"),),
            ),
            now=_PERSONAL_NOW,
        )
        later = client.post(_PERSONAL_KEYS)

    earlier_task = asyncio.create_task(earlier)
    later_task = asyncio.create_task(_start_after(entered, later))
    try:
        await asyncio.wait_for(queued.wait(), timeout=3)
        await _wait_for_database_block(
            factory, waiter=backends["second"], blocker=backends["first"]
        )
        async with factory() as probe:
            if first == "visit":
                assert (
                    await probe.scalar(
                        text("SELECT id FROM web_people WHERE id = :id FOR UPDATE NOWAIT"),
                        {"id": person.id},
                    )
                    == person.id
                ), "issuance must leave the person unlocked while waiting for the session"
            if first == "login":
                assert (
                    await probe.scalar(
                        text("SELECT id FROM accounts WHERE id = :id FOR KEY SHARE NOWAIT"),
                        {"id": person.account_id},
                    )
                    == person.account_id
                ), "issuance must leave the account unlocked for the login audit"
    finally:
        release.set()
        results = await asyncio.gather(earlier_task, later_task, return_exceptions=True)
    if first == "visit":
        assert [response.status_code for response in results] == [200, 201]
    elif first == "issue":
        assert [response.status_code for response in results] == [201, 200]
    else:
        assert results[0].merged is False and results[1].status_code == 201
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 1


async def _start_after(entered, operation):
    try:
        await entered.wait()
    except asyncio.CancelledError:
        operation.close()
        raise
    return await operation


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ("attachment", "link"),
        ("deleted-principal", "link"),
        ("foreign", "membership"),
        ("member", "membership"),
        ("sync", "membership"),
    ],
)
async def test_personal_key_owner_rechecks_attachment_and_membership(
    personal_web, monkeypatch, change, expected
):
    from daimon.core import personal_keys
    from daimon.core.stores import identity, workspace_members
    from sqlalchemy import text

    client, factory, person, principal, _, _, _ = personal_web
    discover = personal_keys.personal_key_owner

    async def after_discovery(db, **kwargs):
        found = await discover(db, **kwargs)
        assert not isinstance(found, str)
        async with factory.begin() as writer:
            if change == "attachment":
                await identity.create_platform_principal(
                    writer,
                    account_id=person.account_id,
                    tenant_id=person.tenant_id,
                    platform="discord",
                    external_id="1002",
                )
            elif change == "deleted-principal":
                await identity.delete_for_principal(
                    writer, principal_id=principal.id, kind="platform"
                )
            elif change == "foreign":
                await writer.execute(
                    text("UPDATE platform_principals SET foreign_home_id = 'outside'")
                )
            elif change == "member":
                await workspace_members.replace_members(
                    writer,
                    tenant_id=person.tenant_id,
                    members={"1002": False},
                    workspace_name="Example",
                    now=_PERSONAL_NOW,
                )
            else:
                await writer.execute(text("DELETE FROM workspace_member_syncs"))
        return found

    monkeypatch.setattr(personal_keys, "personal_key_owner", after_discovery)
    refused = await client.post(_PERSONAL_KEYS)
    details = {
        "link": "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
        "membership": "You don’t have access to company data in this workspace.",
    }
    assert (refused.status_code, refused.json()) == (403, {"detail": details[expected]})
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 0
        assert (
            await identity.personal_key_owner(
                db,
                tenant_id=person.tenant_id,
                account_id=person.account_id,
            )
            == expected
        )


async def test_personal_key_account_lock_blocks_new_principal_attachments(
    personal_web, monkeypatch
):
    from daimon.core import personal_keys
    from daimon.core.stores import identity
    from sqlalchemy import text

    client, factory, person, _, _, _, _ = personal_web
    locked = asyncio.Event()
    release = asyncio.Event()
    backends = {}
    complete_owner = personal_keys.lock_personal_key_owner

    async def hold(db, **kwargs):
        result = await complete_owner(db, **kwargs)
        backends["issuer"] = await db.scalar(text("SELECT pg_backend_pid()"))
        locked.set()
        await release.wait()
        return result

    async def attach():
        await locked.wait()
        async with factory.begin() as db:
            backends["writer"] = await db.scalar(text("SELECT pg_backend_pid()"))
            await identity.create_platform_principal(
                db,
                account_id=person.account_id,
                tenant_id=person.tenant_id,
                platform="discord",
                external_id="1002",
            )

    monkeypatch.setattr(personal_keys, "lock_personal_key_owner", hold)
    issuing = asyncio.create_task(client.post(_PERSONAL_KEYS))
    attaching = asyncio.create_task(attach())
    try:
        await asyncio.wait_for(locked.wait(), timeout=3)
        async with asyncio.timeout(2):
            async with factory() as observer:
                while "writer" not in backends and not attaching.done():
                    await observer.scalar(text("SELECT 1"))
        async with factory() as observer, asyncio.timeout(2):
            while not await observer.scalar(
                text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
                {"blocker": backends["issuer"], "waiter": backends["writer"]},
            ):
                assert not attaching.done(), "attachment completed inside the protected issuance"
    finally:
        release.set()
        issued, _ = await asyncio.gather(issuing, attaching, return_exceptions=True)
    assert issued.status_code == 201


@pytest.mark.parametrize("operation", ["issue", "revoke"])
async def test_account_erasure_and_personal_key_issuance_are_ordered(
    personal_web, monkeypatch, operation
):
    from daimon.core import personal_keys, purge
    from daimon.core.mcp_auth import verify_personal_read_key
    from sqlalchemy import text

    client, factory, person, _, _, settings, _ = personal_web
    entered = asyncio.Event()
    queued = asyncio.Event()
    release = asyncio.Event()
    backends = {}
    browser_lock = personal_keys.lock_current_person
    erasure_lock = purge.mux_erasure_store.lock_for_erasure

    async def hold(db, **kwargs):
        result = await browser_lock(db, **kwargs)
        backends["browser"] = await db.scalar(text("SELECT pg_backend_pid()"))
        entered.set()
        await release.wait()
        return result

    async def observe(db, **kwargs):
        backends["purge"] = await db.scalar(text("SELECT pg_backend_pid()"))
        queued.set()
        await erasure_lock(db, **kwargs)

    if operation == "revoke":
        issued = await client.post(_PERSONAL_KEYS)
        assert issued.status_code == 201
        request = client.delete(f"{_PERSONAL_KEYS}/{issued.json()['id']}")
    else:
        request = client.post(_PERSONAL_KEYS)
    monkeypatch.setattr(personal_keys, "lock_current_person", hold)
    monkeypatch.setattr(purge.mux_erasure_store, "lock_for_erasure", observe)
    browser = asyncio.create_task(request)
    deletion = asyncio.create_task(
        _start_after(entered, purge.purge_account(sm=factory, account_id=person.account_id))
    )
    try:
        await asyncio.wait_for(queued.wait(), timeout=3)
        await _wait_for_database_block(
            factory, waiter=backends["purge"], blocker=backends["browser"]
        )
    finally:
        release.set()
        browser_result, erased = await asyncio.gather(browser, deletion, return_exceptions=True)
    assert browser_result.status_code == (201 if operation == "issue" else 200)
    assert erased.db.mcp_tokens == 1
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 0
        if operation == "issue":
            assert (
                await verify_personal_read_key(
                    db,
                    settings=settings,
                    token=browser_result.json()["token"],
                )
                is None
            )


async def test_personal_key_follows_membership_and_never_adopts_a_recreated_principal(personal_web):
    from daimon.core.mcp_auth import inspect_personal_read_key, verify_personal_read_key
    from daimon.core.purge import purge_principal
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role
    from daimon.core.stores.identity import create_platform_principal
    from daimon.core.stores.workspace_members import replace_members
    from sqlalchemy import text

    client, factory, person, principal, _, settings, _ = personal_web
    async with factory.begin() as db:
        await set_role(db, person.account_id, Role.ADMIN)
    reply = await client.post(_PERSONAL_KEYS)
    assert reply.status_code == 201
    token, jti = reply.json()["token"], uuid.UUID(reply.json()["id"])
    async with factory.begin() as db:
        await set_role(db, person.account_id, Role.USER)
    async with factory() as db:
        assert await verify_personal_read_key(db, settings=settings, token=token) is not None
    async with factory.begin() as db:
        await db.execute(text("UPDATE web_people SET status = 'suspended'"))
    async with factory() as db:
        assert await inspect_personal_read_key(db, settings=settings, token=token) == "suspended"
        assert await verify_personal_read_key(db, settings=settings, token=token) is None
    async with factory.begin() as db:
        await db.execute(text("UPDATE web_people SET status = 'active'"))
        await replace_members(
            db,
            tenant_id=person.tenant_id,
            members={},
            workspace_name="Example",
            now=_PERSONAL_NOW,
        )
    async with factory() as db:
        assert await inspect_personal_read_key(db, settings=settings, token=token) == "membership"
    async with factory.begin() as db:
        await replace_members(
            db,
            tenant_id=person.tenant_id,
            members={"1001": False},
            workspace_name="Example",
            now=_PERSONAL_NOW,
        )
    async with factory() as db:
        assert await verify_personal_read_key(db, settings=settings, token=token) is not None

    await purge_principal(sm=factory, principal_id=principal.id, kind="platform")
    async with factory() as db:
        row = await mcp_tokens.get_mcp_token(db, jti=jti)
        assert row is not None
        assert await inspect_personal_read_key(db, settings=settings, token=token) == "link"
    async with factory.begin() as db:
        recreated = await create_platform_principal(
            db,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            platform="discord",
            external_id="1001",
        )
    assert recreated.id != principal.id
    async with factory() as db:
        assert await inspect_personal_read_key(db, settings=settings, token=token) is None


@pytest.mark.parametrize("failure", ["dependency", "signing", "audit", "commit"])
async def test_personal_key_operational_failures_never_return_a_bearer(
    personal_web,
    monkeypatch,
    failure,
):
    import jwt as pyjwt
    from daimon.adapters.web import profile
    from daimon.core.stores import web_sessions
    from sqlalchemy import event, text
    from sqlalchemy.exc import OperationalError

    client, factory, _, _, _, _, _ = personal_web

    def refuse(*args, **kwargs):
        raise OperationalError("test operation", None, OSError("test failure"))

    async def unavailable(*args, **kwargs):
        refuse()

    def cannot_sign(*args, **kwargs):
        raise pyjwt.exceptions.PyJWTError("test failure")

    engine = factory.kw["bind"].sync_engine
    commits = 0

    def refuse_issuer_commit(_connection):
        nonlocal commits
        commits += 1
        if commits == 2:
            refuse()

    if failure == "dependency":
        monkeypatch.setattr(web_sessions, "get_live_session_with_person", unavailable)
    elif failure == "signing":
        monkeypatch.setattr(pyjwt, "encode", cannot_sign)
    elif failure == "audit":
        monkeypatch.setattr(profile, "audit", unavailable)
    else:
        event.listen(engine, "commit", refuse_issuer_commit)
    try:
        reply = await client.post(_PERSONAL_KEYS)
    finally:
        if failure == "commit":
            event.remove(engine, "commit", refuse_issuer_commit)
    assert (reply.status_code, reply.json()) == (
        503,
        {"detail": "Daimon can’t check your access right now. Try again later."},
    )
    assert reply.headers["Cache-Control"] == "no-store"
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 0
        assert await db.scalar(text("SELECT count(*) FROM web_audit")) == 0


@pytest.mark.parametrize("personal_web", ["slack", "teams", "evaluation"], indirect=True)
async def test_personal_issuance_requires_a_supported_team(personal_web):
    from sqlalchemy import text

    client, factory, *_ = personal_web
    reply = await client.post(_PERSONAL_KEYS)
    assert (reply.status_code, reply.json()) == (
        403,
        {"detail": "You don’t have access to company data in this workspace."},
    )
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 0
        assert await db.scalar(text("SELECT count(*) FROM web_audit")) == 0


@pytest.mark.parametrize(
    ("case", "status", "detail"),
    [
        ("foreign", 403, "You don’t have access to company data in this workspace."),
        (
            "second-present",
            403,
            "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
        ),
        (
            "second-foreign",
            403,
            "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
        ),
        (
            "second-absent",
            403,
            "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
        ),
        (
            "wrong-home",
            403,
            "Daimon can’t match this key to your workspace account. Sign in with your workspace account.",
        ),
        ("archived-recent", 403, "You don’t have access to company data in this workspace."),
        ("archived-due", 401, "Sign in to continue."),
        ("unready", 403, "You don’t have access to company data in this workspace."),
        ("retired", 403, "You don’t have access to company data in this workspace."),
    ],
)
async def test_personal_key_requires_unique_current_team_standing(
    personal_web, case, status, detail
):
    from daimon.core.stores.identity import create_platform_principal, mark_principal_foreign
    from daimon.core.stores.workspace_members import replace_members
    from daimon.testing.factories import make_tenant
    from sqlalchemy import text

    client, factory, person, principal, _, _, _ = personal_web
    async with factory.begin() as db:
        if case.startswith("second-"):
            added = await create_platform_principal(
                db,
                tenant_id=person.tenant_id,
                account_id=person.account_id,
                platform="discord",
                external_id="1002",
            )
            if case == "second-foreign":
                await mark_principal_foreign(db, principal_id=added.id, home_id="outside")
            if case != "second-absent":
                await replace_members(
                    db,
                    tenant_id=person.tenant_id,
                    members={"1001": False, "1002": False},
                    workspace_name="Example",
                    now=_PERSONAL_NOW,
                )
        if case == "foreign":
            await mark_principal_foreign(db, principal_id=principal.id, home_id="outside")
        if case == "wrong-home":
            elsewhere = await make_tenant(db, workspace_id="456")
            await db.execute(text("UPDATE accounts SET tenant_id = :id"), {"id": elsewhere.id})
        if case.startswith("archived"):
            await db.execute(text("UPDATE tenants SET archived_at = :at"), {"at": _PERSONAL_NOW})
        if case == "archived-due":
            await db.execute(
                text("UPDATE web_sessions SET roles_checked_at = :at"),
                {"at": _PERSONAL_NOW - timedelta(minutes=15)},
            )
        if case == "unready":
            await db.execute(text("UPDATE tenants SET provision_status = 'provisioning'"))
        if case == "retired":
            await db.execute(text("UPDATE tenants SET retired_at = :at"), {"at": _PERSONAL_NOW})
    reply = await client.post(_PERSONAL_KEYS)
    assert (reply.status_code, reply.json()) == (status, {"detail": detail})
    async with factory() as db:
        assert await db.scalar(text("SELECT count(*) FROM mcp_tokens")) == 0
        assert await db.scalar(text("SELECT count(*) FROM web_audit")) == 0
