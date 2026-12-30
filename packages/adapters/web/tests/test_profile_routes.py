"""`/api/profile/*`: a person's own data, and nobody else's."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import anthropic
import httpx
import pytest
from daimon.adapters.web import profile as profile_module
from daimon.core import privacy as privacy_module
from daimon.core import purge as purge_module
from daimon.core._models import WebPerson
from daimon.core.config import Settings
from daimon.core.errors import StoreError
from daimon.core.features.registry import BACKEND_NAMES
from daimon.core.platform_words import WORDS
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores import (
    accounts,
    connector_tokens,
    erasure_capture,
    erasure_work,
    mcp_tokens,
    privacy_session_deletes,
    tenants,
    web_chat,
    web_identities,
    web_invites,
    web_people,
    web_sessions,
    workspace_members,
)
from daimon.core.stores import connections as connections_store
from daimon.core.stores.domain import CHAT_PLATFORMS, FeatureTarget, Platform, WebPersonRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.web_admin import token_sha256
from daimon.core.web_identity import PLATFORM_OF, VerifiedIdentity, link_web_identity
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.mcp_sign_ins import SignInVaults
from daimon.testing.turn_router import build_turn_router
from mux.profiles import (
    INLINE_REUSE,
    MANAGED_AGENTS,
    PERSISTENT_WORKSPACE,
    PROVIDER_LABELS,
)
from sqlalchemy import event, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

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

pytestmark = pytest.mark.usefixtures("provider_keys")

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
        self,
        *,
        delete_enabled: bool = True,
        visitor: bool = False,
        enrolled: bool = False,
        anthropic: anthropic.AsyncAnthropic | None = None,
    ) -> AsyncIterator[tuple[httpx.AsyncClient, Workspace]]:
        ws = await funded_workspace(self.factory)
        if visitor:
            ws = Workspace(ws.tenant_id, await visitor_of(self.factory, ws))
        router = build_turn_router(str(ws.tenant_id))
        self.vaults = SignInVaults(router)
        self.turns = build_turns(self.factory, router, self.tmp_path)
        self.token = await signed_in(self.factory, ws.person)
        async with self.factory() as db:
            tenant = await tenants.get_tenant(db, ws.tenant_id)
        assert tenant is not None
        self.workspace = f"{tenant.platform}:{tenant.external_id}"
        self.declaration = {
            "name": "records",
            "url": "https://records.example/mcp",
            "issuer": "example",
            "audience": "records",
            "workspaces": [self.workspace],
            "door": {"tools": [], "erasure": True},
        }
        async with self.client_for(
            enrolled=enrolled, delete_enabled=delete_enabled, anthropic=anthropic
        ) as client:
            yield client, ws

    @asynccontextmanager
    async def client_for(
        self,
        *,
        enrolled: bool,
        delete_enabled: bool = True,
        anthropic: anthropic.AsyncAnthropic | None = None,
    ):
        settings = Settings(
            _env_file=None,  # pyright: ignore[reportCallIssue]
            database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
            mcp_identity={"servers": [self.declaration] if enrolled else []},
            privacy={"delete_enabled": delete_enabled},  # pyright: ignore[reportArgumentType]
        )
        async with self.web_client(
            web_settings(),
            sessionmaker=self.factory,
            turns=self.turns,
            settings=settings,
            anthropic=anthropic,
        ) as client:
            client.cookies.set(_SESSION, self.token, domain="web.example.com")
            client.headers.update(_OWN)
            yield client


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
    assert body["memory"] == [] and body["connections"] == [], (
        f"stored notes are not listed: {body}"
    )


@pytest.mark.parametrize(
    ("visitor", "agents_off"),
    [(False, False), (True, False), (False, True)],
    ids=["member", "visitor", "agents module off"],
)
async def test_profile_names_a_real_agent_and_forgets_its_planted_store(
    rig: Rig, visitor: bool, agents_off: bool
) -> None:
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores.agent_memory_stores import (
        get_personal_memory_store_id,
        insert_personal_memory_store,
    )
    from mux.testing.drivers.anthropic.ma import (
        FakeMemoryStoreState,
        build_fake_anthropic,
        combine_handlers,
        make_fake_ma_handler,
        make_fake_memory_store_handler,
    )

    state = FakeMemoryStoreState()
    memory_handler = make_fake_memory_store_handler(state)
    ma_handler = make_fake_ma_handler()
    opened: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.startswith("/v1/memory_stores/"):
            opened.append(str(request.url))
        return combine_handlers(memory_handler, ma_handler)(request)

    upstream = build_fake_anthropic(handler)
    async with rig.open(anthropic=upstream) as (client, ws):
        if agents_off:
            async with rig.factory.begin() as db:
                await set_feature_value(
                    db,
                    tenant_id=ws.tenant_id,
                    target=FeatureTarget("workspace"),
                    key="web.agents",
                    value="off",
                    set_by=None,
                    surface="web",
                )
        agent = await upstream.beta.agents.create(
            name="daimon",
            model="claude-sonnet-4-6",
            metadata={"daimon_tenant": str(ws.tenant_id), "daimon_name": "daimon"},
        )
        unrelated = await upstream.beta.agents.create(
            name="private",
            model="claude-sonnet-4-6",
            metadata={"daimon_tenant": str(ws.tenant_id), "daimon_name": "private"},
        )
        if visitor:
            invited = await visitor_of(rig.factory, ws, agent_ids=(agent.id,))
            ws = Workspace(ws.tenant_id, invited)
            client.cookies.set(
                _SESSION, await signed_in(rig.factory, invited), domain="web.example.com"
            )
        store = await upstream.beta.memory_stores.create(name="personal")
        await upstream.beta.memory_stores.memories.create(
            store.id, path="/private.md", content="never show this"
        )
        agent_id = derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=agent.id)
        other_store = await upstream.beta.memory_stores.create(name="someone-elses")
        await upstream.beta.memory_stores.memories.create(
            other_store.id, path="/other.md", content="another person's notes"
        )
        async with rig.factory.begin() as db:
            tenant = await tenants.get_tenant(db, ws.tenant_id)
            assert tenant is not None
            other = await make_account(db, tenant=tenant)
            await insert_personal_memory_store(
                db,
                tenant_id=ws.tenant_id,
                agent_id=agent_id,
                account_id=ws.person.account_id,
                memory_store_id=store.id,
            )
            await insert_personal_memory_store(
                db,
                tenant_id=ws.tenant_id,
                agent_id=derive_agent_uuid(tenant_id=ws.tenant_id, ma_agent_id=unrelated.id),
                account_id=other.id,
                memory_store_id=other_store.id,
            )
        response = await client.get("/api/profile")
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["agents"] == [{"id": str(agent_id), "name": "daimon"}]
        assert body["memory"] == []
        assert body["sign_ins"] and "connections" in body
        assert opened == [], "the selector must not open the planted store"
        if visitor or agents_off:
            assert (await client.get("/api/agents")).status_code == 403
        if visitor:
            assert ws.person.invite_id is not None
            async with rig.factory() as db:
                invited_ids = await web_invites.invited_agent_ids(
                    db, tenant_id=ws.tenant_id, invite_id=ws.person.invite_id
                )
            assert invited_ids == frozenset({agent.id})
        gone = await client.post(f"/api/profile/memory/{body['agents'][0]['id']}/forget")
        assert gone.status_code == 200, gone.text
        assert gone.json() == {"removed": 1}
        records = await upstream.beta.memory_stores.memories.list(store.id, path_prefix="/")
        assert [item.path async for item in records] == []
        others = await upstream.beta.memory_stores.memories.list(other_store.id, path_prefix="/")
        assert [item.path async for item in others] == ["/other.md"]
        async with rig.factory() as db:
            assert (
                await get_personal_memory_store_id(
                    db, tenant_id=ws.tenant_id, agent_id=agent_id, account_id=ws.person.account_id
                )
                == store.id
            )


async def test_profile_still_offers_and_forgets_notes_for_a_removed_agent(rig: Rig) -> None:
    from daimon.core.stores.agent_memory_stores import insert_personal_memory_store
    from mux.testing.drivers.anthropic.ma import (
        FakeMemoryStoreState,
        build_fake_anthropic,
        combine_handlers,
        make_fake_ma_handler,
        make_fake_memory_store_handler,
    )

    memory = FakeMemoryStoreState()
    upstream = build_fake_anthropic(
        combine_handlers(make_fake_memory_store_handler(memory), make_fake_ma_handler())
    )
    async with rig.open(anthropic=upstream) as (client, ws):
        store = await upstream.beta.memory_stores.create(name="personal")
        await upstream.beta.memory_stores.memories.create(
            store.id, path="/old.md", content="still erasable"
        )
        removed_agent_id = uuid.uuid4()
        async with rig.factory.begin() as db:
            await insert_personal_memory_store(
                db,
                tenant_id=ws.tenant_id,
                agent_id=removed_agent_id,
                account_id=ws.person.account_id,
                memory_store_id=store.id,
            )
        profile_response = await client.get("/api/profile")
        assert profile_response.status_code == 200, profile_response.text
        assert profile_response.json()["agents"] == [
            {"id": str(removed_agent_id), "name": "Removed agent"}
        ]
        gone = await client.post(f"/api/profile/memory/{removed_agent_id}/forget")
        assert gone.status_code == 200, gone.text
        assert gone.json() == {"removed": 1}
        records = await upstream.beta.memory_stores.memories.list(store.id, path_prefix="/")
        assert [item.path async for item in records] == []


async def test_a_person_sees_and_ends_their_sign_in_to_a_connection(rig: Rig) -> None:
    """Only the person's own sign-in lists, under the connection's name, and only it ends:
    also where Connections is off, as here."""
    async with rig.open() as (client, ws):
        other = await funded_workspace(rig.factory)
        async with rig.factory.begin() as db:
            await set_feature_value(
                db, tenant_id=ws.tenant_id, target=FeatureTarget("workspace"), key="connections",
                value="off", set_by=None, surface="web",
            )  # fmt: skip
            mine = await connections_store.create_connection(
                db, tenant_id=ws.tenant_id, key="docs", name="Docs", url="https://docs.example.com/mcp",
                sign_in="person", signed_server=None, added_by=None,
            )  # fmt: skip
            await connections_store.create_connection(
                db, tenant_id=ws.tenant_id, key="open", name="Open", url="https://open.example.com/mcp",
                sign_in="none", signed_server=None, added_by=None,
            )  # fmt: skip
            for account in (ws.person.account_id, other.person.account_id):
                await connector_tokens.upsert_connector_token(
                    db, tenant_id=ws.tenant_id, account_id=account, agent_id=mine.id,
                    server_url=mine.url, access_token_encrypted=b"t", refresh_token_encrypted=None,
                    token_endpoint="https://auth.example.com/token", client_id="c",
                    client_secret_encrypted=None, token_endpoint_auth_method="none", scope=None,
                    resource=None, expires_at=None, refresh_owner="daimon", now=datetime.now(UTC),
                )  # fmt: skip
        body = (await client.get("/api/profile")).json()
        ended = await client.delete(f"/api/integrations/connections/{mine.id}/sign-in")
        after = (await client.get("/api/profile")).json()
        async with rig.factory() as db:
            others = await connector_tokens.has_token(
                db, agent_id=mine.id, account_id=other.person.account_id
            )
    assert body["connections"] == [{"kind": "connection", "label": "Docs", "key": str(mine.id)}], (
        body
    )
    assert (ended.status_code, after["connections"], others) == (204, [], True), ended.text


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


async def test_deleting_says_which_sign_ins_are_still_at_anthropic(rig: Rig) -> None:
    vaults = SignInVaults()
    vaults.router.add_agent_list()
    async with (
        rig.open() as (_, ws),
        rig.client_for(enrolled=False, anthropic=vaults.client()) as client,
    ):
        vaults.hold(ws.person.account_id, uuid.uuid4())
        vaults.refusing = True
        done = await client.post(
            "/api/profile/delete",
            json={"confirm": ws.person.display_name, "account_id": str(ws.person.account_id)},
        )
        assert done.status_code == 200, done.text
        assert done.json()["warnings"] == [
            "Daimon is still deleting your saved sign-ins and conversations from Anthropic. "
            "You do not need to do anything."
        ]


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
        assert done.json() == {"ok": True, "receiver_cleanup_queued": False, "warnings": []}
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
        assert preview["scope"].count(_RECEIVER_SCOPE) == 1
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
        assert done.json() == {"ok": True, "receiver_cleanup_queued": False, "warnings": []}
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


_RECEIVER_SCOPE = (
    "Connected servers may also have records about your account, such as sign-ins, links "
    "and search receipts. Deletion requests to those servers may finish later. "
    "Copied messages and files follow their original sources."
)


@pytest.fixture
def committed_rig(
    web_client: WebClientFactory, db_clean: None, db_committing_engine: AsyncEngine, tmp_path: Path
) -> Rig:
    return Rig(
        async_sessionmaker(db_committing_engine, expire_on_commit=False), tmp_path, web_client
    )


@pytest.mark.parametrize(
    ("enrolled", "at_post", "preserved", "queued"),
    [
        (False, False, False, False),
        (False, True, False, True),
        (True, False, False, False),
        (True, True, False, True),
        (False, False, True, True),
    ],
)
async def test_web_delete_receipt_follows_commit_when_enrollment_changes(
    committed_rig: Rig,
    enrolled: bool,
    at_post: bool,
    preserved: bool,
    queued: bool,
) -> None:
    async with committed_rig.open(enrolled=enrolled) as (client, ws):
        if preserved:
            async with committed_rig.factory.begin() as db:
                await erasure_work.ensure_work(
                    db,
                    account_id=ws.person.account_id,
                    workspace=committed_rig.workspace,
                    server="records",
                    issuer="example",
                    origin="https://records.example:443",
                )
        preview_response = await client.get("/api/profile/delete")
        assert preview_response.status_code == 200
        preview = preview_response.json()
        _assert_preview_identity(preview, ws.person, "Discord server")
        assert preview["scope"].count(_RECEIVER_SCOPE) == int(enrolled or preserved)
        async with committed_rig.client_for(enrolled=at_post) as posting:
            done = await posting.post(
                "/api/profile/delete",
                json={
                    "confirm": preview["display_name"],
                    "account_id": preview["account_id"],
                },
            )

            assert done.status_code == 200, done.text
            assert done.json() == {"ok": True, "receiver_cleanup_queued": queued, "warnings": []}
            assert done.headers["set-cookie"].startswith(f"{_SESSION}=")
            assert "max-age=0" in done.headers["set-cookie"].lower()
            assert _SESSION not in posting.cookies
        async with committed_rig.factory() as db:
            assert not await accounts.account_exists(db, account_id=ws.person.account_id)
            assert [
                row.workspace
                for row in await erasure_work.for_account(db, account_id=ws.person.account_id)
            ] == ([committed_rig.workspace] if queued else [])


@pytest.mark.parametrize("disappears", [False, True])
async def test_web_delete_preview_failure_is_explicit(
    committed_rig: Rig,
    monkeypatch: pytest.MonkeyPatch,
    disappears: bool,
) -> None:
    for env in DEFAULT_KEY_ENV.values():
        monkeypatch.delenv(env, raising=False)
    async with committed_rig.open(enrolled=True) as (client, ws):
        if disappears:
            read = privacy_module.read_only_snapshot

            @asynccontextmanager
            async def missing(sessions):
                await purge_module.purge_account(
                    sm=sessions, account_id=ws.person.account_id, doors=(), confirmation=None
                )
                async with read(sessions) as db:
                    yield db

            monkeypatch.setattr(privacy_module, "read_only_snapshot", missing)
        else:

            async def failed(*_args, **_kwargs):
                raise StoreError("routing unavailable")

            monkeypatch.setattr(erasure_capture, "routes_for_tenants", failed)

        preview = await client.get("/api/profile/delete")
        if disappears:
            assert preview.status_code == 200, preview.text
            _assert_preview_identity(preview.json(), ws.person, "Discord server")
            assert preview.json()["scope"] == [
                "This deletes Daimon's records about you and tries to delete your conversations stored at Anthropic.",
                "Shared agents and their memory stay, and other people may keep using them.",
            ]
        else:
            assert preview.status_code == 503
            assert preview.json() == {
                "detail": (
                    "I couldn't check which connected servers would receive deletion requests. Please try again."
                )
            }
        async with committed_rig.factory() as db:
            assert (
                await accounts.account_exists(db, account_id=ws.person.account_id) is not disappears
            )
            assert await erasure_work.for_account(db, account_id=ws.person.account_id) == ()


@pytest.mark.parametrize(
    ("failure", "message", "code", "committed"),
    [
        (
            "recording",
            "I couldn't save the deletion requests, so nothing was deleted. Please try again.",
            None,
            False,
        ),
        (
            "uncertain",
            "I couldn't confirm whether your account was deleted. Please check with the person who runs this service before trying again.",
            "delete_commit_uncertain",
            True,
        ),
        (
            "contention",
            "Deleting your account didn't finish, so nothing was deleted. Try again in a minute.",
            None,
            False,
        ),
    ],
)
async def test_web_delete_recording_and_commit_errors(
    committed_rig: Rig,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
    message: str,
    code: str | None,
    committed: bool,
) -> None:
    async with committed_rig.open(enrolled=True) as (client, ws):
        preview = (await client.get("/api/profile/delete")).json()
        if failure == "recording":

            async def failed(*_args, **_kwargs):
                raise StoreError("routing unavailable")

            monkeypatch.setattr(erasure_capture, "routes_for_tenants", failed)
        elif failure == "uncertain":
            commit = AsyncSession.commit

            async def lose_acknowledgement(session):
                await commit(session)
                raise OSError("connection lost after commit")

            monkeypatch.setattr(AsyncSession, "commit", lose_acknowledgement)
        else:

            async def lock_unavailable(db, **_kwargs):
                await db.execute(
                    text("DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='55P03'; END $$")
                )

            monkeypatch.setattr(erasure_capture, "lock_capture_tenants", lock_unavailable)
            monkeypatch.setattr(purge_module, "PURGE_ATTEMPTS", 1)

        result = await client.post(
            "/api/profile/delete",
            json={
                "confirm": preview["display_name"],
                "account_id": preview["account_id"],
            },
        )
        assert result.status_code == 503
        assert result.json() == {"detail": message}
        assert result.headers.get("X-Daimon-Error") == code
        assert "set-cookie" not in result.headers
        assert _SESSION in client.cookies
        async with committed_rig.factory() as db:
            assert (
                not await accounts.account_exists(db, account_id=ws.person.account_id)
            ) is committed
            assert bool(await erasure_work.pending_ids(db)) is committed


@pytest.mark.parametrize(
    "change", ["switch", "end", "suspend", "relink", "expire", "missing-session", "missing-person"]
)
async def test_web_delete_uses_locked_browser_identity(
    committed_rig: Rig,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    sm = committed_rig.factory
    other = await funded_workspace(sm)
    async with committed_rig.open(enrolled=True) as (client, ws):
        preview = (await client.get("/api/profile/delete")).json()
        token = token_sha256(client.cookies[_SESSION])
        async with sm.begin() as db:
            live = await web_sessions.get_live_session_with_person(
                db, token_sha256=token, now=datetime.now(UTC)
            )
            assert live is not None
            web_session, person = live
            if change in ("switch", "missing-session"):
                await web_sessions.add_people(db, session_id=web_session.id, people=[other.person])
        checked = []
        check = purge_module.lock_current_person

        async def track(db, **kwargs):
            checked.append(kwargs["person"].id)
            return await check(db, **kwargs)

        async def change_after_auth(**kwargs):
            async with sm.begin() as db:
                if change in ("switch", "missing-session"):
                    assert (
                        await web_sessions.switch_person(
                            db, session_id=web_session.id, tenant_id=other.tenant_id
                        )
                        is not None
                    )
                    if change == "missing-session":
                        await web_sessions.remove_people(
                            db, session_id=web_session.id, person_ids=[person.id]
                        )
                elif change == "end":
                    await web_sessions.delete_session(db, token_sha256=token)
                elif change == "missing-person":
                    await db.execute(
                        text("DELETE FROM web_people WHERE id = :id"), {"id": person.id}
                    )
                elif change == "suspend":
                    await web_people.update_person(db, person_id=person.id, status="suspended")
                elif change == "relink":
                    await db.execute(
                        update(WebPerson)
                        .where(WebPerson.id == person.id)
                        .values(
                            account_id=other.person.account_id,
                        )
                    )
            return await purge_module.purge_account(**kwargs)

        def database_clock(_conn, _cursor, statement, params, _context, _executemany):
            if change == "expire":
                statement = statement.replace(
                    "clock_timestamp()", f"TIMESTAMPTZ '{web_session.expires_at.isoformat()}'"
                )
            return statement, params

        monkeypatch.setattr(profile_module, "purge_account", change_after_auth)
        monkeypatch.setattr(purge_module, "lock_current_person", track)
        engine = db_committing_engine.sync_engine
        event.listen(engine, "before_cursor_execute", database_clock, retval=True)
        try:
            done = await client.post(
                "/api/profile/delete",
                json={
                    "confirm": preview["display_name"],
                    "account_id": preview["account_id"],
                },
            )
        finally:
            event.remove(engine, "before_cursor_execute", database_clock)
        assert done.status_code == 403, done.text
        assert done.json() == {"detail": "That isn't here any more."}
        assert done.headers.get("X-Daimon-Error") == "stale_delete_confirmation"
        assert "set-cookie" not in done.headers
        assert checked == (
            [] if change in ("end", "relink", "missing-session", "missing-person") else [person.id]
        )
        async with sm() as db:
            assert await accounts.account_exists(db, account_id=ws.person.account_id)
            assert await accounts.account_exists(db, account_id=other.person.account_id)
            assert await erasure_work.for_account(db, account_id=ws.person.account_id) == ()


async def test_browser_confirmation_locks_the_current_person(
    committed_rig: Rig,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = committed_rig.factory
    checked = asyncio.Event()
    release = asyncio.Event()
    changing = asyncio.Event()
    backends = {}
    check = purge_module.lock_current_person
    accounts_at_commit: list[int] = []

    def observe_commit(session: Session) -> None:
        if session.in_nested_transaction():
            return
        query = text("SELECT count(*) FROM accounts WHERE id = :id")
        rows = session.execute(query, {"id": ws.person.account_id})
        accounts_at_commit.append(rows.scalar_one())

    async def hold_confirmation(db, **kwargs):
        result = await check(db, **kwargs)
        assert result is None
        event.listen(db.sync_session, "before_commit", observe_commit)
        backends["delete"] = await db.scalar(text("SELECT pg_backend_pid()"))
        checked.set()
        await release.wait()
        return result

    monkeypatch.setattr(purge_module, "lock_current_person", hold_confirmation)
    async with committed_rig.open(enrolled=True) as (client, ws):
        preview = (await client.get("/api/profile/delete")).json()

        async def suspend():
            await checked.wait()
            async with sm.begin() as writer:
                backends["writer"] = await writer.scalar(text("SELECT pg_backend_pid()"))
                changing.set()
                await web_people.update_person(writer, person_id=ws.person.id, status="suspended")

        deletion = asyncio.create_task(
            client.post(
                "/api/profile/delete",
                json={"confirm": preview["display_name"], "account_id": preview["account_id"]},
            )
        )
        writer = asyncio.create_task(suspend())
        try:
            async with asyncio.timeout(5):
                await changing.wait()
                await _wait_for_database_block(
                    factory=sm, waiter=backends["writer"], blocker=backends["delete"]
                )
                async with sm() as db:
                    assert await accounts.account_exists(db, account_id=ws.person.account_id)
                    assert await erasure_work.pending_ids(db) == ()
        finally:
            release.set()
            result, _ = await asyncio.gather(deletion, writer)

        assert accounts_at_commit == [0]
        assert result.status_code == 200 and result.json() == {
            "ok": True,
            "receiver_cleanup_queued": True,
            "warnings": [],
        }
        async with sm() as db:
            assert not await accounts.account_exists(db, account_id=ws.person.account_id)
            assert len(await erasure_work.pending_ids(db)) == 1


async def test_receiver_completion_before_render_keeps_the_committed_receipt(
    committed_rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    sm = committed_rig.factory
    paused = asyncio.Event()
    release = asyncio.Event()

    async def hold_vaults(*_args, **_kwargs):
        paused.set()
        await release.wait()
        return True

    # The step after the commit that this test holds: the vaults at Anthropic.
    monkeypatch.setattr(purge_module, "anthropic_configured", lambda _: True)
    monkeypatch.setattr(purge_module, "_delete_owed_vaults", hold_vaults)
    monkeypatch.setattr(
        purge_module, "delete_personal_memory_stores_for_account", AsyncMock(return_value=True)
    )
    async with committed_rig.open(
        enrolled=True, anthropic=anthropic.AsyncAnthropic(api_key="synthetic")
    ) as (client, ws):
        preview = (await client.get("/api/profile/delete")).json()
        deletion = asyncio.create_task(
            client.post(
                "/api/profile/delete",
                json={
                    "confirm": preview["display_name"],
                    "account_id": preview["account_id"],
                },
            )
        )
        try:
            async with asyncio.timeout(5):
                await paused.wait()
                async with sm.begin() as db:
                    assert not await accounts.account_exists(db, account_id=ws.person.account_id)
                    (request_id,) = await erasure_work.pending_ids(db)
                    work = await erasure_work.get_pending(db, request_id=request_id)
                    assert isinstance(work, erasure_work.ErasureWorkRow)
                    assert await erasure_work.apply_answer(
                        db,
                        work=work,
                        body=b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}',
                    )
                async with sm.begin() as db:
                    work = await erasure_work.get_pending(db, request_id=request_id)
                    assert isinstance(work, erasure_work.ErasureWorkRow)
                    assert await erasure_work.apply_answer(
                        db,
                        work=work,
                        body=b'{"v":1,"op":"erase","erased":true,"counts":{"records":2}}',
                    )
                async with sm() as db:
                    assert await erasure_work.get_pending(db, request_id=request_id) == "missing"
                    assert await erasure_work.pending_ids(db) == ()
        finally:
            release.set()
            result = await deletion

        assert result.status_code == 200
        assert result.json() == {
            "ok": True,
            "receiver_cleanup_queued": True,
            "warnings": [
                "Daimon is still deleting your conversations from Anthropic. "
                "You do not need to do anything."
            ],
        }
        async with sm() as db:
            assert await erasure_work.get_pending(db, request_id=request_id) == "missing"


async def _wait_for_database_block(factory, *, waiter, blocker):
    from sqlalchemy import text

    async with factory() as observer:
        async with asyncio.timeout(2):
            while not await observer.scalar(
                text("SELECT :blocker = ANY(pg_blocking_pids(:waiter))"),
                {"blocker": blocker, "waiter": waiter},
            ):
                pass
