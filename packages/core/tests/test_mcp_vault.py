"""Tests for daimon.core.mcp_vault.ensure_agent_mcp_vault.

Uses httpx.MockTransport wired into AsyncAnthropic rather than AsyncMock on
client.beta.vaults — per guideline:testing, transport-level fakes validate
SDK signature drift; method-level mocks silently accept wrong kwargs.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import uuid
from collections.abc import Callable
from typing import Any, cast

import httpx
import jwt as pyjwt
import pytest
from anthropic import AsyncAnthropic
from daimon.core.mcp_vault import (
    GITHUB_SOURCE,
    SOURCE_METADATA_KEY,
    add_external_mcp_credential,
    chat_mcp_credential,
    ensure_agent_mcp_vault,
)
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.shared_helpers import vault_obj as _vault_obj
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


async def _account(factory):
    async with factory() as db, db.begin():
        tenant = await make_tenant(db, platform="discord")
        account = await make_account(db, tenant=tenant)
    return account.id


async def _metadata(factory, account_id, agent_id):
    async with factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db,
            account_id=account_id,
            agent_id=agent_id,
            jwt_secret=b"a" * 32,
            public_url="https://mcp.example.com/mcp",
            now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        )
    return payload["metadata"]


def _make_client(handler: httpx.MockTransport) -> AsyncAnthropic:
    return AsyncAnthropic(
        api_key="sk-test",
        http_client=httpx.AsyncClient(transport=handler),
    )


@pytest.mark.parametrize("legacy", [False, True])
async def test_ensure_agent_mcp_vault_returns_existing_oldest_when_present(
    db_session_factory: async_sessionmaker[AsyncSession],
    legacy: bool,
) -> None:
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    fresh_metadata = await _metadata(db_session_factory, account_id, agent_id)
    display = f"daimon-mcp:{account_id}:{agent_id}"
    calls: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(f"{req.method} {req.url.path}")
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={
                    "data": [
                        _vault_obj("vlt_old", display, "2026-04-01T00:00:00Z"),
                        _vault_obj("vlt_new", display, "2026-04-23T00:00:00Z"),
                        _vault_obj("vlt_other", "unrelated", "2026-04-01T00:00:00Z"),
                    ],
                    "has_more": False,
                    "first_id": "vlt_old",
                    "last_id": "vlt_other",
                },
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_old/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_existing",
                            "metadata": {} if legacy else fresh_metadata,
                            "type": "credential",
                            "vault_id": "vlt_old",
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": "https://mcp.example.com/mcp",
                            },
                        }
                    ],
                    "has_more": False,
                },
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_old/credentials/vcrd_existing":
            body = json.loads(req.content)
            claims = pyjwt.decode(
                body["auth"]["token"],
                b"a" * 32,
                algorithms=["HS256"],
                options={"verify_exp": False},
            )
            assert claims["chat_agent_id"] == str(agent_id)
            assert claims["sub"] == str(account_id)
            assert "agent_id" not in claims and "internal" not in claims
            assert body["metadata"]["daimon_chat_identity"] == str(agent_id)
            assert body["metadata"]["daimon_chat_jti"] == claims["jti"]
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_existing",
                    "type": "credential",
                    "vault_id": "vlt_old",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": "https://mcp.example.com/mcp",
                    },
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    vault_id = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_old", "must pick oldest matching display_name"
    # Warm path verifies the credential URL matches; no rebind needed when it does.
    expected = ["GET /v1/vaults", "GET /v1/vaults/vlt_old/credentials"]
    if legacy:
        expected.extend(
            [
                "GET /v1/vaults/vlt_old/credentials",
                "POST /v1/vaults/vlt_old/credentials/vcrd_existing",
            ]
        )
    assert calls == expected, (
        "must list creds to verify URL match, but not create/delete when matching"
    )


async def test_ensure_agent_mcp_vault_walks_vault_pages_at_max_page_size(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The vault lookup asks for 100-vault pages and finds a match past page one."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    fresh_metadata = await _metadata(db_session_factory, account_id, agent_id)
    display = f"daimon-mcp:{account_id}:{agent_id}"
    list_params: list[dict[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            list_params.append(dict(req.url.params))
            if "page" not in req.url.params:
                first = [_vault_obj("vlt_other", "unrelated", "2026-04-01T00:00:00Z")]
                return httpx.Response(200, json={"data": first, "next_page": "p2"})
            mine = [_vault_obj("vlt_mine", display, "2026-04-02T00:00:00Z")]
            return httpx.Response(200, json={"data": mine, "next_page": None})
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_mine/credentials":
            credential = {
                "id": "vcrd_existing",
                "metadata": fresh_metadata,
                "type": "credential",
                "vault_id": "vlt_mine",
                "auth": {"type": "static_bearer", "mcp_server_url": "https://mcp.example.com/mcp"},
            }
            return httpx.Response(200, json={"data": [credential], "has_more": False})
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    vault_id = await ensure_agent_mcp_vault(
        _make_client(httpx.MockTransport(handler)),
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_mine", "the match on the second page must be found"
    assert [p.get("limit") for p in list_params] == ["100", "100"], (
        f"every vault page must request the maximum page size, got {list_params}"
    )


async def test_ensure_agent_mcp_vault_cold_path_creates_vault_and_credential(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    created_bodies: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [], "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            body = json.loads(req.content)
            created_bodies.append(body)
            assert body == {"display_name": display}
            return httpx.Response(
                200,
                json=_vault_obj("vlt_new", display, "2026-04-24T00:00:00Z"),
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_new/credentials":
            body = json.loads(req.content)
            created_bodies.append(body)
            assert body["auth"]["type"] == "static_bearer"
            assert body["auth"]["mcp_server_url"] == "https://mcp.example.com/mcp"
            assert isinstance(body["auth"]["token"], str)
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_new",
                    "type": "credential",
                    "vault_id": "vlt_new",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": "https://mcp.example.com/mcp",
                    },
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    vault_id = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_new"
    assert len(created_bodies) == 2, "must POST vault, then credential"


def _cold_path_handler(
    display_name: str,
    captured: list[dict[str, Any]],
) -> Callable[[httpx.Request], httpx.Response]:
    """Cold-path handler: no vaults exist; record credential POST bodies."""

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [], "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json=_vault_obj("vlt_new", display_name, "2026-04-24T00:00:00Z"),
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_new/credentials":
            body = json.loads(req.content)
            captured.append(body)
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_new",
                    "type": "vault_credential",
                    "vault_id": "vlt_new",
                    "metadata": {},
                    "created_at": "2026-04-24T00:00:00Z",
                    "updated_at": "2026-04-24T00:00:00Z",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": "https://mcp.example.com/mcp",
                    },
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    return handler


async def test_ensure_agent_mcp_vault_cold_path_mints_chat_identity_jwt(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Cold-path credentials identify the executing agent without platform wire claims."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    captured: list[dict[str, Any]] = []
    secret = b"a" * 32

    client = _make_client(httpx.MockTransport(_cold_path_handler(display, captured)))
    await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=secret,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert len(captured) == 1, "exactly one credential POST on cold path"
    token = captured[0]["auth"]["token"]
    # Inspect-only: signature verification is the MCP verifier's job; here we assert claim shape.
    claims = pyjwt.decode(token, secret, algorithms=["HS256"], options={"verify_exp": False})
    assert claims["chat_agent_id"] == str(agent_id)
    assert "agent_id" not in claims
    assert "platform" not in claims, "minted token must carry no platform wire claim"
    assert "guild_id" not in claims, "minted token must carry no guild_id wire claim"


def _credential_obj(
    *,
    credential_id: str,
    vault_id: str,
    mcp_server_url: str,
) -> dict[str, Any]:
    """Validated construction via the SDK model — serialized for the wire."""
    from anthropic.types.beta.vaults import (
        BetaManagedAgentsCredential,
        BetaManagedAgentsStaticBearerAuthResponse,
    )

    return BetaManagedAgentsCredential(
        id=credential_id,
        type="vault_credential",
        vault_id=vault_id,
        metadata={},
        created_at=dt.datetime(2026, 4, 1, tzinfo=dt.UTC),
        updated_at=dt.datetime(2026, 4, 1, tzinfo=dt.UTC),
        auth=BetaManagedAgentsStaticBearerAuthResponse(
            type="static_bearer",
            mcp_server_url=mcp_server_url,
        ),
    ).model_dump(mode="json")


async def test_ensure_agent_mcp_vault_warm_path_url_drift_creates_at_new_url_without_sweeping(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """URL drift: a fresh credential is POSTed at the current ``public_url`` and the prior
    daimon-mcp credential is left as an inert orphan. We do NOT delete on URL drift because
    the vault is shared with user-added external MCP credentials whose URLs we cannot
    authenticate as "ours" — sweeping would silently nuke user data on the first deploy-URL
    change."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    public_url = "https://mcp.example.com/mcp"
    stale_url = "https://old-tunnel.example.com/mcp"

    call_log: list[tuple[str, str]] = []
    created_bodies: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        call_log.append((req.method, req.url.path))
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={
                    "data": [_vault_obj("vlt_warm", display, "2026-04-01T00:00:00Z")],
                    "has_more": False,
                },
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_stale",
                            "type": "credential",
                            "vault_id": "vlt_warm",
                            "auth": {"type": "static_bearer", "mcp_server_url": stale_url},
                        }
                    ],
                    "has_more": False,
                },
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            body = json.loads(req.content)
            created_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_fresh",
                    "type": "credential",
                    "vault_id": "vlt_warm",
                    "auth": {"type": "static_bearer", "mcp_server_url": public_url},
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    vault_id = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url=public_url,
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_warm"
    deletes = [c for c in call_log if c[0] == "DELETE"]
    assert deletes == [], (
        f"URL drift must NOT delete the prior credential (user-MCP data-loss guard); got {deletes}"
    )
    assert ("POST", "/v1/vaults/vlt_warm/credentials") in call_log, (
        "must POST a fresh credential with the current URL"
    )
    assert len(created_bodies) == 1, "exactly one credential POST"
    assert created_bodies[0]["auth"]["mcp_server_url"] == public_url, (
        "fresh credential targets the current public_url"
    )
    assert created_bodies[0]["auth"]["type"] == "static_bearer", (
        "fresh credential is a static_bearer"
    )


async def test_ensure_agent_mcp_vault_warm_path_with_matching_url_skips_rebind(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """When the existing credential already matches public_url, no rebind happens —
    list creds to verify match, then return without mutation."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    fresh_metadata = await _metadata(db_session_factory, account_id, agent_id)
    display = f"daimon-mcp:{account_id}:{agent_id}"
    public_url = "https://mcp.example.com/mcp"

    call_log: list[tuple[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        call_log.append((req.method, req.url.path))
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={
                    "data": [_vault_obj("vlt_warm", display, "2026-04-01T00:00:00Z")],
                    "has_more": False,
                },
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_ok",
                            "metadata": fresh_metadata,
                            "type": "credential",
                            "vault_id": "vlt_warm",
                            "auth": {"type": "static_bearer", "mcp_server_url": public_url},
                        }
                    ],
                    "has_more": False,
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    vault_id = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url=public_url,
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_warm"
    mutating = [c for c in call_log if c[0] in ("POST", "DELETE")]
    assert mutating == [], f"matching URL must not mutate credentials; got {mutating}"


async def test_ensure_agent_mcp_vault_rebind_preserves_external_mcp_credentials(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """URL-drift: no credential is deleted when public_url changes across deploys.

    The per-agent vault holds the daimon-mcp credential AND any external
    MCP credentials added separately (GitHub Copilot via
    add_github_copilot_credential, plus user-added MCPs via
    add_external_mcp_credential). When daimon's public_url changes across
    deploys, NO credentials are deleted — we just create a fresh credential
    at the new URL. The prior daimon-mcp credential is left as an inert orphan;
    user-added external creds are left strictly alone.

    Latent footgun this guards against: first URL drift after a user adds
    any external MCP would silently nuke their creds. The fix is to not
    sweep at all on URL drift (we cannot authenticate "ours" vs theirs).
    """
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    public_url = "https://mcp.example.com/mcp"
    stale_daimon_url = "https://old-tunnel.example.com/mcp"
    github_copilot_url = "https://api.githubcopilot.com/mcp"

    deleted_cred_ids: list[str] = []
    created_bodies: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={
                    "data": [_vault_obj("vlt_warm", display, "2026-04-01T00:00:00Z")],
                    "has_more": False,
                },
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_stale_daimon",
                            "type": "credential",
                            "vault_id": "vlt_warm",
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": stale_daimon_url,
                            },
                        },
                        {
                            "id": "vcrd_github_copilot",
                            "type": "credential",
                            "vault_id": "vlt_warm",
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": github_copilot_url,
                            },
                        },
                    ],
                    "has_more": False,
                },
            )
        if req.method == "DELETE" and req.url.path.startswith("/v1/vaults/vlt_warm/credentials/"):
            cred_id = req.url.path.rsplit("/", 1)[-1]
            deleted_cred_ids.append(cred_id)
            return httpx.Response(200, json={"id": cred_id, "deleted": True})
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            body = json.loads(req.content)
            created_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_fresh",
                    "type": "credential",
                    "vault_id": "vlt_warm",
                    "auth": {"type": "static_bearer", "mcp_server_url": public_url},
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url=public_url,
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert deleted_cred_ids == [], (
        f"URL drift must NOT delete any credential (user-MCP data-loss guard); "
        f"the stale daimon-mcp cred is left as an inert orphan and external "
        f"MCP creds are untouched. got deletions: {deleted_cred_ids}"
    )
    assert len(created_bodies) == 1, "exactly one credential POST at the new URL"
    assert created_bodies[0]["auth"]["mcp_server_url"] == public_url, (
        "fresh credential targets the current public_url"
    )


async def test_ensure_agent_mcp_vault_oauth_callback_path_mints_claimless_jwt(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """oauth_github.py call path — must mint a claim-less JWT (account-scoped only)."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    captured: list[dict[str, Any]] = []
    secret = b"a" * 32

    client = _make_client(httpx.MockTransport(_cold_path_handler(display, captured)))
    await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=secret,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert len(captured) == 1
    token = captured[0]["auth"]["token"]
    # Inspect-only: signature verification is the MCP verifier's job; here we assert claim shape.
    claims = pyjwt.decode(token, secret, algorithms=["HS256"], options={"verify_exp": False})
    assert "platform" not in claims, "oauth callback path stays claim-less"
    assert "guild_id" not in claims, "oauth callback path stays claim-less"


# ----- add_external_mcp_credential -----


def _stateful_vault_handler(
    *,
    initial_vaults: list[dict[str, Any]],
    per_vault_creds: dict[str, list[dict[str, Any]]],
    created_bodies: list[dict[str, Any]],
    deleted_ids: list[str],
    vault_create_bodies: list[dict[str, Any]] | None = None,
    next_vault_id: str = "vlt_new",
) -> Callable[[httpx.Request], httpx.Response]:
    """Stateful handler modeling per-vault credential lists."""
    vaults = list(initial_vaults)
    creds = dict(per_vault_creds)

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": vaults, "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            body = json.loads(req.content)
            if vault_create_bodies is not None:
                vault_create_bodies.append(body)
            new_vault = _vault_obj(next_vault_id, body["display_name"], "2026-04-24T00:00:00Z")
            vaults.append(new_vault)
            creds.setdefault(next_vault_id, [])
            return httpx.Response(200, json=new_vault)
        # credentials endpoints
        for vid in list(creds.keys()) + ([next_vault_id] if next_vault_id not in creds else []):
            if req.method == "GET" and req.url.path == f"/v1/vaults/{vid}/credentials":
                return httpx.Response(200, json={"data": creds.get(vid, []), "has_more": False})
            if req.method == "POST" and req.url.path == f"/v1/vaults/{vid}/credentials":
                body = json.loads(req.content)
                created_bodies.append(body)
                cred: dict[str, Any] = {
                    "id": f"vcrd_{vid}_{len(creds.get(vid, []))}",
                    "type": "vault_credential",
                    "vault_id": vid,
                    "metadata": {},
                    "created_at": "2026-04-24T00:00:00Z",
                    "updated_at": "2026-04-24T00:00:00Z",
                    "auth": body["auth"],
                }
                creds.setdefault(vid, []).append(cred)
                return httpx.Response(200, json=cred)
            if req.method == "DELETE" and req.url.path.startswith(f"/v1/vaults/{vid}/credentials/"):
                cred_id = req.url.path.rsplit("/", 1)[-1]
                deleted_ids.append(cred_id)
                creds[vid] = [c for c in creds.get(vid, []) if c.get("id") != cred_id]
                return httpx.Response(200, json={"id": cred_id, "deleted": True})
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    return handler


async def test_add_external_mcp_credential_creates_when_no_prior_credential(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Vault exists for agent; no prior credential at target URL.
    Lists vault, lists creds, POSTs new credential. No DELETEs."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    target_url = "https://ga4.example.com/mcp"
    target_token = "secret_token_abcd"

    created_bodies: list[dict[str, Any]] = []
    deleted_ids: list[str] = []

    handler = _stateful_vault_handler(
        initial_vaults=[_vault_obj("vlt_acct", display, "2026-04-01T00:00:00Z")],
        per_vault_creds={
            "vlt_acct": [
                {
                    "id": "vcrd_daimon",
                    "type": "credential",
                    "vault_id": "vlt_acct",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": "https://mcp.example.com/mcp",
                    },
                }
            ]
        },
        created_bodies=created_bodies,
        deleted_ids=deleted_ids,
    )

    client = _make_client(httpx.MockTransport(handler))
    await add_external_mcp_credential(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"x" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        mcp_server_url=target_url,
        token=target_token,
        session_factory=db_session_factory,
    )

    assert deleted_ids == [], (
        f"no DELETE expected when no prior credential at URL; got {deleted_ids}"
    )
    assert len(created_bodies) == 1, "exactly one credential POST"
    assert created_bodies[0]["auth"] == {
        "type": "static_bearer",
        "mcp_server_url": target_url,
        "token": target_token,
    }, "credential body must carry the supplied URL and token"


async def test_add_external_mcp_credential_replaces_existing_credential_at_same_url(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Replace path: an existing static_bearer credential at the same URL is DELETEd,
    then a new one POSTed. Credentials at OTHER URLs are not touched."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    target_url = "https://ga4.example.com/mcp"
    other_url = "https://other.example.com/mcp"

    deleted_ids: list[str] = []
    created_bodies: list[dict[str, Any]] = []

    handler = _stateful_vault_handler(
        initial_vaults=[_vault_obj("vlt_acct", display, "2026-04-01T00:00:00Z")],
        per_vault_creds={
            "vlt_acct": [
                {
                    "id": "vcrd_prior",
                    "type": "credential",
                    "vault_id": "vlt_acct",
                    "auth": {"type": "static_bearer", "mcp_server_url": target_url},
                },
                {
                    "id": "vcrd_other",
                    "type": "credential",
                    "vault_id": "vlt_acct",
                    "auth": {"type": "static_bearer", "mcp_server_url": other_url},
                },
            ]
        },
        created_bodies=created_bodies,
        deleted_ids=deleted_ids,
    )

    client = _make_client(httpx.MockTransport(handler))
    await add_external_mcp_credential(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"x" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        mcp_server_url=target_url,
        token="fresh_token",
        session_factory=db_session_factory,
    )

    assert deleted_ids == ["vcrd_prior"], (
        f"only the prior credential at the target URL must be deleted; got {deleted_ids}"
    )
    assert len(created_bodies) == 1
    assert created_bodies[0]["auth"]["mcp_server_url"] == target_url
    assert created_bodies[0]["auth"]["token"] == "fresh_token"


async def test_add_external_mcp_credential_bootstraps_vault_when_missing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """If no vault exists matching daimon-mcp:{account_id}:{agent_id}, the helper
    bootstraps the per-agent vault (creates it + daimon-mcp JWT) then writes the cred.
    No DaimonError is raised."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    target_url = "https://ext.example.com/mcp"
    target_token = "tok_bootstrap"

    vault_create_bodies: list[dict[str, Any]] = []
    created_bodies: list[dict[str, Any]] = []
    deleted_ids: list[str] = []

    handler = _stateful_vault_handler(
        initial_vaults=[],  # no vaults exist initially
        per_vault_creds={},
        created_bodies=created_bodies,
        deleted_ids=deleted_ids,
        vault_create_bodies=vault_create_bodies,
        next_vault_id="vlt_new",
    )

    client = _make_client(httpx.MockTransport(handler))
    await add_external_mcp_credential(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"s" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        mcp_server_url=target_url,
        token=target_token,
        session_factory=db_session_factory,
    )

    assert len(vault_create_bodies) == 1, (
        "bootstrap must POST to create the vault when it doesn't exist"
    )
    assert vault_create_bodies[0]["display_name"] == display, (
        "bootstrapped vault must use the per-agent display name"
    )
    # Two credential POSTs: one for daimon-mcp JWT (bootstrap), one for the external cred.
    assert len(created_bodies) == 2, "bootstrap creates daimon-mcp JWT cred, then the external cred"
    # The last credential is the external one.
    assert created_bodies[-1]["auth"]["mcp_server_url"] == target_url, (
        "last cred POST must be the external MCP credential"
    )
    assert created_bodies[-1]["auth"]["token"] == target_token, (
        "external credential must carry the supplied token"
    )


# ----- NEW: SC-1, SC-3c, SC-4 regression tests -----


async def test_ensure_agent_mcp_vault_cold_path_creates_per_agent_vault(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """SC-1: cold path creates vault named daimon-mcp:{account_id}:{agent_id}."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    expected_display = f"daimon-mcp:{account_id}:{agent_id}"
    created_vault_bodies: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": [], "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            body = json.loads(req.content)
            created_vault_bodies.append(body)
            return httpx.Response(
                200, json=_vault_obj("vlt_1", body["display_name"], "2026-04-24T00:00:00Z")
            )
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_1/credentials":
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_1",
                    "type": "vault_credential",
                    "vault_id": "vlt_1",
                    "metadata": {},
                    "created_at": "2026-04-24T00:00:00Z",
                    "updated_at": "2026-04-24T00:00:00Z",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": "https://mcp.example.com/mcp",
                    },
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    result_id = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"k" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert result_id == "vlt_1", "must return the created vault id"
    assert len(created_vault_bodies) == 1, "must POST exactly one vault"
    assert created_vault_bodies[0]["display_name"] == expected_display, (
        f"vault display_name must be {expected_display!r}; "
        f"got {created_vault_bodies[0]['display_name']!r}"
    )


async def test_two_agents_one_account_get_distinct_vaults(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """SC-1: two distinct agent_ids under one account_id produce two distinct vault create calls."""
    account_id = await _account(db_session_factory)
    agent_a = uuid.uuid4()
    agent_b = uuid.uuid4()

    created_vault_display_names: list[str] = []
    existing_vaults: list[dict[str, Any]] = []
    per_vault_creds: dict[str, list[dict[str, Any]]] = {}
    vault_counter = [0]

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": list(existing_vaults), "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            body = json.loads(req.content)
            dn = body["display_name"]
            created_vault_display_names.append(dn)
            vault_counter[0] += 1
            vid = f"vlt_{vault_counter[0]}"
            vault = _vault_obj(vid, dn, "2026-04-24T00:00:00Z")
            existing_vaults.append(vault)
            per_vault_creds[vid] = []
            return httpx.Response(200, json=vault)
        for vid in list(per_vault_creds.keys()):
            if req.method == "GET" and req.url.path == f"/v1/vaults/{vid}/credentials":
                return httpx.Response(200, json={"data": per_vault_creds[vid], "has_more": False})
            if req.method == "POST" and req.url.path == f"/v1/vaults/{vid}/credentials":
                body = json.loads(req.content)
                cred: dict[str, Any] = {
                    "id": f"vcrd_{vid}_{len(per_vault_creds[vid])}",
                    "type": "vault_credential",
                    "vault_id": vid,
                    "metadata": {},
                    "created_at": "2026-04-24T00:00:00Z",
                    "updated_at": "2026-04-24T00:00:00Z",
                    "auth": body["auth"],
                }
                per_vault_creds[vid].append(cred)
                return httpx.Response(200, json=cred)
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))

    vault_a = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_a,
        jwt_secret=b"k" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )
    vault_b = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_b,
        jwt_secret=b"k" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_a != vault_b, "two agents under one account must resolve to two distinct vault ids"
    assert len(created_vault_display_names) == 2, (
        "two POSTs to /v1/vaults must occur — one per agent"
    )
    expected_a = f"daimon-mcp:{account_id}:{agent_a}"
    expected_b = f"daimon-mcp:{account_id}:{agent_b}"
    assert expected_a in created_vault_display_names, (
        f"vault for agent A must use display_name {expected_a!r}"
    )
    assert expected_b in created_vault_display_names, (
        f"vault for agent B must use display_name {expected_b!r}"
    )


async def test_agent_x_vault_never_holds_agent_y_external_cred(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """SC-3c regression: credential written for agent A is NOT visible
    in the vault resolved for agent B.

    The handler models per-vault credential lists as dict[vault_id, list[cred]].
    """
    account_id = await _account(db_session_factory)
    agent_a = uuid.uuid4()
    agent_b = uuid.uuid4()
    display_a = f"daimon-mcp:{account_id}:{agent_a}"
    display_b = f"daimon-mcp:{account_id}:{agent_b}"
    ext_url = "https://ext.example.com/mcp"

    # Start with both vaults pre-created; agent B's vault is empty.
    vaults = [
        _vault_obj("vlt_a", display_a, "2026-04-01T00:00:00Z"),
        _vault_obj("vlt_b", display_b, "2026-04-01T00:00:00Z"),
    ]
    per_vault_creds: dict[str, list[dict[str, Any]]] = {
        "vlt_a": [],
        "vlt_b": [],
    }
    created_bodies: list[dict[str, Any]] = []
    deleted_ids: list[str] = []

    handler = _stateful_vault_handler(
        initial_vaults=vaults,
        per_vault_creds=per_vault_creds,
        created_bodies=created_bodies,
        deleted_ids=deleted_ids,
    )

    client = _make_client(httpx.MockTransport(handler))

    # Write external cred for agent A.
    await add_external_mcp_credential(
        client,
        account_id=account_id,
        agent_id=agent_a,
        jwt_secret=b"s" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        mcp_server_url=ext_url,
        token="tok_a",
        session_factory=db_session_factory,
    )

    # Assert agent B's vault has no credential at ext_url.
    agent_b_creds = per_vault_creds["vlt_b"]
    b_has_ext_url = any(c.get("auth", {}).get("mcp_server_url") == ext_url for c in agent_b_creds)
    assert not b_has_ext_url, (
        f"agent B's vault must not contain a credential at {ext_url!r} "
        f"written for agent A; got agent B creds: {agent_b_creds}"
    )


async def test_ensure_agent_mcp_vault_does_not_restamp_matching_url_credential(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """No delete+recreate on a matching-URL credential.

    When the vault already has a static_bearer credential at the current public_url,
    ensure_agent_mcp_vault must leave it in place — no DELETE, no extra POST.
    The warm re-stamp race (A3) is eliminated: the long-lived credential is
    identity-stable and nothing per-turn mutates it.
    """
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    fresh_metadata = await _metadata(db_session_factory, account_id, agent_id)
    display = f"daimon-mcp:{account_id}:{agent_id}"
    public_url = "https://mcp.example.com/mcp"
    call_log: list[tuple[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        call_log.append((req.method, req.url.path))
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={
                    "data": [_vault_obj("vlt_warm", display, "2026-04-01T00:00:00Z")],
                    "has_more": False,
                },
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_existing",
                            "metadata": fresh_metadata,
                            "type": "credential",
                            "vault_id": "vlt_warm",
                            "auth": {"type": "static_bearer", "mcp_server_url": public_url},
                        }
                    ],
                    "has_more": False,
                },
            )
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))
    vault_id = await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url=public_url,
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_warm", "must return the existing warm vault"
    mutating = [c for c in call_log if c[0] in ("DELETE", "POST")]
    assert mutating == [], (
        f"matching-URL warm vault must NOT trigger any DELETE or POST "
        f"(warm re-stamp race A3 eliminated); got: {mutating}"
    )


async def test_ensure_agent_mcp_vault_long_lived_credential_never_carries_is_admin(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The long-lived Discord vault credential never carries is_admin.

    This guards the invariant that ensure_agent_mcp_vault cannot bake privilege
    escalation into the daimon-mcp credential that an in-flight session or future
    turn reuses. is_admin must never appear on the cold-path minted token.
    """
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    captured: list[dict[str, object]] = []
    secret = b"k" * 32

    client = _make_client(httpx.MockTransport(_cold_path_handler(display, captured)))
    await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=secret,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert len(captured) == 1, "exactly one credential POST on cold path"
    token = captured[0]["auth"]["token"]  # type: ignore[index]
    claims = pyjwt.decode(token, secret, algorithms=["HS256"], options={"verify_exp": False})  # type: ignore[arg-type]
    assert "is_admin" not in claims, (
        "long-lived vault credential must NEVER carry is_admin; "
        "a non-admin acting in a thread the creator started must not inherit admin "
        "from a frozen credential"
    )
    assert "internal" not in claims, (
        "long-lived Discord vault credential must NEVER carry internal claim — "
        "only mint_internal_mcp_token emits internal (ADMIN-02)"
    )


async def test_minted_jwt_has_chat_identity_without_restricted_agent_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Chat execution identity must not select the external agent-chat surface."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    captured: list[dict[str, Any]] = []
    secret = b"k" * 32

    client = _make_client(httpx.MockTransport(_cold_path_handler(display, captured)))
    await ensure_agent_mcp_vault(
        client,
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=secret,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert len(captured) == 1, "exactly one credential POST on cold path"
    token = captured[0]["auth"]["token"]
    claims = pyjwt.decode(token, secret, algorithms=["HS256"], options={"verify_exp": False})

    assert claims["chat_agent_id"] == str(agent_id)
    assert "agent" not in claims, "daimon-mcp JWT must NOT carry an 'agent' claim (SC-4)"
    assert "agent_id" not in claims, "daimon-mcp JWT must NOT carry an 'agent_id' claim (SC-4)"
    # Verify the expected account-scoped claims are present.
    # The account UUID is carried as the JWT `sub` claim.
    assert "sub" in claims, "JWT must carry sub (account) claim"
    # platform and guild_id are NOT carried as wire claims —
    # they are resolved live from the account.
    assert "platform" not in claims, "daimon-mcp JWT must NOT carry a platform wire claim (58.5)"
    assert "guild_id" not in claims, "daimon-mcp JWT must NOT carry a guild_id wire claim (58.5)"


# ----- SYNC-01: concurrency test (real Postgres advisory lock) -----


def _test_dsn() -> str:
    """Read the real test DSN — this test needs two independent Postgres
    connections (advisory locks are connection-scoped), not the shared,
    single-connection ``db_session_factory`` fixture used everywhere else
    in this file."""
    url = os.environ.get("DAIMON_DATABASE__TEST_URL")
    if not url:
        pytest.skip("DAIMON_DATABASE__TEST_URL must be set for the concurrency test")
    return url


async def test_ensure_agent_mcp_vault_concurrent_calls_create_exactly_one_vault() -> None:
    """SYNC-01: two coroutines racing ensure_agent_mcp_vault for the same
    (account_id, agent_id) must observe exactly one POST /v1/vaults, and
    both must resolve to the same vault id.

    Advisory locks are connection-scoped (Pitfall 1, 03-RESEARCH.md) — this
    test opens two independent engines/connections, mirroring the two
    independent MA-client processes (e.g. Discord bot + Slack bot) this
    fix protects against in production. account_id/agent_id are fresh
    uuid4s per test run, so the lock key is inherently unique across
    parallel pytest workers without any extra folding.

    A 0.2s delay is injected inside the cold-path vault-create HTTP handler
    (modeling a slow MA create call) so that, absent the lock, the second
    coroutine's list-then-create window would overlap the first's and both
    would create a vault. With the lock, the second coroutine cannot even
    issue its GET /v1/vaults until the first's advisory-locked transaction
    commits (after vault + credential creation completes).
    """
    dsn = _test_dsn()
    engine_a = create_async_engine(dsn)
    engine_b = create_async_engine(dsn)
    session_factory_a = async_sessionmaker(engine_a, expire_on_commit=False)
    session_factory_b = async_sessionmaker(engine_b, expire_on_commit=False)

    account_id = await _account(session_factory_a)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    public_url = "https://mcp.example.com/mcp"

    vaults: list[dict[str, Any]] = []
    creds: dict[str, list[dict[str, Any]]] = {}
    post_vault_count = 0

    async def handler(req: httpx.Request) -> httpx.Response:
        nonlocal post_vault_count
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(200, json={"data": list(vaults), "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults":
            post_vault_count += 1
            # Model a slow MA create call — the race window this test proves
            # the advisory lock closes.
            await asyncio.sleep(0.2)
            body = json.loads(req.content)
            assert body["display_name"] == display
            vault = _vault_obj("vlt_race", body["display_name"], "2026-04-24T00:00:00Z")
            vaults.append(vault)
            creds["vlt_race"] = []
            return httpx.Response(200, json=vault)
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_race/credentials":
            return httpx.Response(200, json={"data": creds.get("vlt_race", []), "has_more": False})
        if req.method == "POST" and req.url.path == "/v1/vaults/vlt_race/credentials":
            body = json.loads(req.content)
            cred = {
                "id": "vcrd_race",
                "type": "vault_credential",
                "vault_id": "vlt_race",
                "metadata": body["metadata"],
                "created_at": "2026-04-24T00:00:00Z",
                "updated_at": "2026-04-24T00:00:00Z",
                "auth": body["auth"],
            }
            creds.setdefault("vlt_race", []).append(cred)
            return httpx.Response(200, json=cred)
        raise AssertionError(f"unexpected call: {req.method} {req.url}")

    client = _make_client(httpx.MockTransport(handler))

    try:
        vault_id_a, vault_id_b = await asyncio.gather(
            ensure_agent_mcp_vault(
                client,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=b"a" * 32,
                public_url=public_url,
                now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
                session_factory=session_factory_a,
            ),
            ensure_agent_mcp_vault(
                client,
                account_id=account_id,
                agent_id=agent_id,
                jwt_secret=b"a" * 32,
                public_url=public_url,
                now=dt.datetime(2026, 4, 24, tzinfo=dt.UTC),
                session_factory=session_factory_b,
            ),
        )
    finally:
        await engine_a.dispose()
        await engine_b.dispose()

    assert post_vault_count == 1, (
        f"exactly one POST /v1/vaults must occur across both concurrent callers; "
        f"got {post_vault_count} — the advisory lock failed to serialize the race"
    )
    assert vault_id_a == vault_id_b == "vlt_race", (
        "both concurrent callers must resolve to the same (single) created vault"
    )


async def test_add_external_mcp_credential_replaces_the_callers_oauth_grant_at_that_url(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A pasted token for a server the person had signed in to replaces the
    grant: one credential per URL, and the create would otherwise be a 409."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    target_url = "https://mcp.notion.com/mcp"

    deleted_ids: list[str] = []
    created_bodies: list[dict[str, Any]] = []
    handler = _stateful_vault_handler(
        initial_vaults=[_vault_obj("vlt_acct", display, "2026-04-01T00:00:00Z")],
        per_vault_creds={
            "vlt_acct": [
                {
                    "id": "vcrd_grant",
                    "type": "credential",
                    "vault_id": "vlt_acct",
                    "auth": {"type": "mcp_oauth", "mcp_server_url": target_url + "/"},
                },
                {
                    "id": "vcrd_other",
                    "type": "credential",
                    "vault_id": "vlt_acct",
                    "auth": {"type": "mcp_oauth", "mcp_server_url": "https://mcp.linear.app/mcp"},
                },
            ]
        },
        created_bodies=created_bodies,
        deleted_ids=deleted_ids,
    )

    await add_external_mcp_credential(
        _make_client(httpx.MockTransport(handler)),
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"x" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 9, 15, tzinfo=dt.UTC),
        mcp_server_url=target_url,
        token="fresh_token",
        session_factory=db_session_factory,
    )

    assert deleted_ids == ["vcrd_grant"], (
        f"only the grant at the target URL goes; got {deleted_ids}"
    )
    assert len(created_bodies) == 1 and created_bodies[0]["auth"]["token"] == "fresh_token", (
        "exactly one fresh static credential is written in the grant's place"
    )


async def test_ensure_agent_mcp_vault_warm_path_counts_a_grant_at_public_url_as_present(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A vault holds one credential per URL: a grant sitting at `public_url` means
    the slot is taken, and creating the JWT next to it would 409 on every session
    create with nothing to heal it."""
    account_id = await _account(db_session_factory)
    agent_id = uuid.uuid4()
    display = f"daimon-mcp:{account_id}:{agent_id}"
    public_url = "https://mcp.example.com/mcp"
    writes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults":
            return httpx.Response(
                200,
                json={
                    "data": [_vault_obj("vlt_warm", display, "2026-04-01T00:00:00Z")],
                    "has_more": False,
                },
            )
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_warm/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_grant",
                            "type": "credential",
                            "vault_id": "vlt_warm",
                            "auth": {"type": "mcp_oauth", "mcp_server_url": public_url + "/"},
                        }
                    ],
                    "has_more": False,
                },
            )
        writes.append(f"{req.method} {req.url.path}")
        return httpx.Response(409, json={"type": "error", "error": {"message": "exists"}})

    vault_id = await ensure_agent_mcp_vault(
        _make_client(httpx.MockTransport(handler)),
        account_id=account_id,
        agent_id=agent_id,
        jwt_secret=b"a" * 32,
        public_url=public_url,
        now=dt.datetime(2026, 9, 15, tzinfo=dt.UTC),
        session_factory=db_session_factory,
    )

    assert vault_id == "vlt_warm"
    assert writes == [], f"a taken slot is not written to; attempted {writes}"


async def test_add_github_copilot_credential_leaves_the_callers_grant_in_place() -> None:
    """The person signed in to GitHub's MCP themselves: their grant outranks the
    agent's PAT and the slot is taken, so nothing is deleted or created."""
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL, add_github_copilot_credential

    writes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_1/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_grant",
                            "type": "credential",
                            "vault_id": "vlt_1",
                            "auth": {"type": "mcp_oauth", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
                        }
                    ],
                    "has_more": False,
                },
            )
        writes.append(f"{req.method} {req.url.path}")
        return httpx.Response(409, json={"type": "error", "error": {"message": "exists"}})

    await add_github_copilot_credential(
        _make_client(httpx.MockTransport(handler)), vault_id="vlt_1", token="ghp_x"
    )

    assert writes == [], f"the grant is neither replaced nor duplicated; attempted {writes}"


async def test_legacy_copilot_credential_is_deleted_then_created() -> None:
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL, add_github_copilot_credential

    writes: list[tuple[str, str, dict[str, object] | None]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": credential_id,
                            "type": "credential",
                            "vault_id": "vlt_1",
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": GITHUB_COPILOT_MCP_URL,
                            },
                        }
                        for credential_id in ("vcrd_old", "vcrd_duplicate")
                    ],
                    "has_more": False,
                },
            )
        writes.append((req.method, req.url.path, json.loads(req.content) if req.content else None))
        if req.method == "DELETE":
            return httpx.Response(204)
        return httpx.Response(
            200,
            json={
                "id": "vcrd_new",
                "type": "credential",
                "vault_id": "vlt_1",
                "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
            },
        )

    await add_github_copilot_credential(
        _make_client(httpx.MockTransport(handler)), vault_id="vlt_1", token="pat-token"
    )
    assert writes == [
        ("DELETE", "/v1/vaults/vlt_1/credentials/vcrd_old", None),
        ("DELETE", "/v1/vaults/vlt_1/credentials/vcrd_duplicate", None),
        (
            "POST",
            "/v1/vaults/vlt_1/credentials",
            {
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": GITHUB_COPILOT_MCP_URL,
                    "token": "pat-token",
                },
                "metadata": {SOURCE_METADATA_KEY: GITHUB_SOURCE},
            },
        ),
    ]


async def test_add_github_copilot_credential_updates_static_token_in_place() -> None:
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL, add_github_copilot_credential

    writes: list[tuple[str, str, dict[str, Any]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_1/credentials":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "vcrd_static",
                            "type": "credential",
                            "vault_id": "vlt_1",
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": GITHUB_COPILOT_MCP_URL,
                            },
                        }
                    ],
                    "has_more": False,
                },
            )
        writes.append((req.method, req.url.path, json.loads(req.content)))
        return httpx.Response(
            200,
            json={
                "id": "vcrd_static",
                "type": "credential",
                "vault_id": "vlt_1",
                "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
            },
        )

    await add_github_copilot_credential(
        _make_client(httpx.MockTransport(handler)),
        vault_id="vlt_1",
        token="new-token",
        in_place=True,
    )
    assert writes == [
        (
            "POST",
            "/v1/vaults/vlt_1/credentials/vcrd_static",
            {
                "auth": {"type": "static_bearer", "token": "new-token"},
                "metadata": {SOURCE_METADATA_KEY: GITHUB_SOURCE},
            },
        )
    ]


async def test_add_github_copilot_credential_removes_duplicate_static_tokens() -> None:
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL, add_github_copilot_credential

    writes: list[tuple[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": credential_id,
                            "type": "credential",
                            "vault_id": "vlt_1",
                            "auth": {
                                "type": "static_bearer",
                                "mcp_server_url": GITHUB_COPILOT_MCP_URL,
                            },
                        }
                        for credential_id in ("vcrd_first", "vcrd_duplicate")
                    ],
                    "has_more": False,
                },
            )
        writes.append((req.method, req.url.path))
        if req.method == "DELETE":
            return httpx.Response(204)
        return httpx.Response(
            200,
            json={
                "id": "vcrd_first",
                "type": "credential",
                "vault_id": "vlt_1",
                "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
            },
        )

    await add_github_copilot_credential(
        _make_client(httpx.MockTransport(handler)),
        vault_id="vlt_1",
        token="new-token",
        in_place=True,
    )
    assert writes == [
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_first"),
        ("DELETE", "/v1/vaults/vlt_1/credentials/vcrd_duplicate"),
    ]


async def test_app_refresh_updates_env_and_copilot_credentials_in_place() -> None:
    from daimon.core.github_app_session import AppSessionAccess, AppToken, add_app_credentials
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL

    credentials = [
        {
            "id": "vcrd_a",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": "GH_TOKEN_I1_0"},
        },
        {
            "id": "vcrd_b",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": "GH_TOKEN_I2_0"},
        },
        {
            "id": "vcrd_repo",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": "GH_TOKEN_OWNER_READ"},
        },
        {
            "id": "vcrd_working",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": "GH_TOKEN"},
        },
        {
            "id": "vcrd_copilot",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
        },
    ]
    writes: list[tuple[str, str, dict[str, Any]]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET" and req.url.path == "/v1/vaults/vlt_1/credentials":
            return httpx.Response(200, json={"data": credentials, "has_more": False})
        writes.append((req.method, req.url.path, json.loads(req.content) if req.content else {}))
        if req.method == "DELETE":
            return httpx.Response(204)
        return httpx.Response(
            200, json=next(item for item in credentials if req.url.path.endswith(str(item["id"])))
        )

    access = AppSessionAccess(
        resources=(),
        tokens=(
            AppToken(uuid.uuid4(), "fresh-a", 1, (11,), "write", "GH_TOKEN_I1_0"),
            AppToken(uuid.uuid4(), "fresh-b", 2, (22,), "write", "GH_TOKEN_I2_0"),
        ),
        working_token="fresh-a",
    )
    await add_app_credentials(
        _make_client(httpx.MockTransport(handler)), vault_id="vlt_1", access=access
    )
    assert {(method, path) for method, path, _ in writes} == {
        ("DELETE", "/v1/vaults/vlt_1/credentials/vcrd_repo"),
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_a"),
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_b"),
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_working"),
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_copilot"),
    }
    assert {
        path.rsplit("/", 1)[-1]: body["auth"]["secret_value"]
        for _, path, body in writes
        if path.endswith(("vcrd_a", "vcrd_b", "vcrd_working"))
    } == {"vcrd_a": "fresh-a", "vcrd_b": "fresh-b", "vcrd_working": "fresh-a"}
    assert next(body for _, path, body in writes if path.endswith("vcrd_copilot"))["auth"] == {
        "type": "static_bearer",
        "token": "fresh-a",
    }


async def test_app_refresh_leaves_retained_installation_credentials_untouched() -> None:
    from daimon.core.github_app_session import AppSessionAccess, AppToken, add_app_credentials
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL

    credentials = [
        {
            "id": f"vcrd_{name}",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": secret_name},
        }
        for name, secret_name in (
            ("a", "GH_TOKEN_I1_0"),
            ("b", "GH_TOKEN_I2_0"),
            ("alias", "GH_TOKEN"),
        )
    ]
    credentials.append(
        {
            "id": "vcrd_copilot",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
        }
    )
    writes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(200, json={"data": credentials, "has_more": False})
        writes.append(f"{req.method} {req.url.path}")
        return httpx.Response(
            200, json=next(item for item in credentials if req.url.path.endswith(str(item["id"])))
        )

    access = AppSessionAccess(
        resources=(),
        tokens=(
            AppToken(uuid.uuid4(), "old-a", 1, (11,), "write", "GH_TOKEN_I1_0"),
            AppToken(uuid.uuid4(), "new-b", 2, (22, 23), "write", "GH_TOKEN_I2_0"),
        ),
        working_token="old-a",
    )
    await add_app_credentials(
        _make_client(httpx.MockTransport(handler)),
        vault_id="vlt_1",
        access=access,
        unchanged_credential_names=frozenset({"GH_TOKEN_I1_0", "GH_TOKEN"}),
    )
    assert writes == ["POST /v1/vaults/vlt_1/credentials/vcrd_b"]


async def test_app_vault_variables_follow_single_multi_single_transition() -> None:
    from daimon.core.github_app_session import AppSessionAccess, AppToken, add_app_credentials
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL

    credentials: dict[str, dict[str, Any]] = {
        "vcrd_alias": {
            "id": "vcrd_alias",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": "GH_TOKEN"},
        },
        "vcrd_copilot": {
            "id": "vcrd_copilot",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
        },
    }
    writes: list[tuple[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        collection = "/v1/vaults/vlt_1/credentials"
        if req.method == "GET" and path == collection:
            return httpx.Response(200, json={"data": list(credentials.values()), "has_more": False})
        writes.append((req.method, path))
        if req.method == "POST" and path == collection:
            body = json.loads(req.content)
            name = body["auth"]["secret_name"]
            credential_id = f"vcrd_{name}"
            credentials[credential_id] = {
                "id": credential_id,
                "type": "credential",
                "vault_id": "vlt_1",
                "auth": {"type": "environment_variable", "secret_name": name},
            }
            return httpx.Response(200, json=credentials[credential_id])
        credential_id = path.removeprefix(f"{collection}/")
        assert credential_id in credentials
        if req.method == "POST":
            return httpx.Response(200, json=credentials[credential_id])
        if req.method == "DELETE":
            del credentials[credential_id]
            return httpx.Response(204)
        raise AssertionError(f"unexpected call: {req.method} {path}")

    def token_names() -> set[str]:
        names: set[str] = set()
        for credential in credentials.values():
            auth = credential["auth"]
            if not isinstance(auth, dict):
                continue
            typed_auth = cast(dict[str, Any], auth)
            if typed_auth.get("type") == "environment_variable":
                names.add(str(typed_auth["secret_name"]))
        return names

    client = _make_client(httpx.MockTransport(handler))
    a = AppToken(uuid.uuid4(), "a-token", 1, (11,), "write", "GH_TOKEN_I1_0")
    b = AppToken(uuid.uuid4(), "b-token", 2, (22,), "write", "GH_TOKEN_I2_0")
    await add_app_credentials(client, vault_id="vlt_1", access=AppSessionAccess((), (a,), a.token))
    assert token_names() == {"GH_TOKEN"}
    assert writes == [
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_alias"),
        ("POST", "/v1/vaults/vlt_1/credentials/vcrd_copilot"),
    ]

    # One installation with two tokens: GH_TOKEN holds only one of them, so each
    # token also gets its own variable for github-repo.sh.
    writes.clear()
    same_installation = AppToken(uuid.uuid4(), "a-write", 1, (12,), "write", "GH_TOKEN_I1_1")
    await add_app_credentials(
        client,
        vault_id="vlt_1",
        access=AppSessionAccess((), (a, same_installation), same_installation.token),
    )
    assert token_names() == {"GH_TOKEN", "GH_TOKEN_I1_0", "GH_TOKEN_I1_1"}
    assert [
        path for method, path in writes if method == "POST" and path.endswith("/credentials")
    ] == ["/v1/vaults/vlt_1/credentials"] * 2
    assert not any(method == "DELETE" for method, _ in writes)

    writes.clear()
    delivered: list[str] = []
    await add_app_credentials(
        client,
        vault_id="vlt_1",
        access=AppSessionAccess((), (a, same_installation), None),
        on_delivered=delivered.append,
    )
    assert token_names() == {"GH_TOKEN", "GH_TOKEN_I1_0", "GH_TOKEN_I1_1"}
    # Without a working token the first token is the alias, as with one token.
    assert delivered == [a.token, same_installation.token, a.token, a.token]

    writes.clear()
    await add_app_credentials(
        client, vault_id="vlt_1", access=AppSessionAccess((), (a, b), a.token)
    )
    assert token_names() == {"GH_TOKEN", "GH_TOKEN_I1_0", "GH_TOKEN_I2_0"}
    assert [
        path for method, path in writes if method == "POST" and path.endswith("/credentials")
    ] == ["/v1/vaults/vlt_1/credentials"]
    assert {path for method, path in writes if method == "DELETE"} == {
        "/v1/vaults/vlt_1/credentials/vcrd_GH_TOKEN_I1_1"
    }

    writes.clear()
    await add_app_credentials(client, vault_id="vlt_1", access=AppSessionAccess((), (b,), b.token))
    assert token_names() == {"GH_TOKEN"}
    assert {path for method, path in writes if method == "DELETE"} == {
        "/v1/vaults/vlt_1/credentials/vcrd_GH_TOKEN_I1_0",
        "/v1/vaults/vlt_1/credentials/vcrd_GH_TOKEN_I2_0",
    }

    writes.clear()
    b_second_chunk = AppToken(uuid.uuid4(), "b-token-two", 2, (23,), "write", "GH_TOKEN_I2_1")
    await add_app_credentials(
        client,
        vault_id="vlt_1",
        access=AppSessionAccess((), (b, b_second_chunk), b.token),
    )
    assert token_names() == {"GH_TOKEN", "GH_TOKEN_I2_0", "GH_TOKEN_I2_1"}
    assert not any(method == "DELETE" for method, _ in writes)

    writes.clear()
    await add_app_credentials(client, vault_id="vlt_1", access=AppSessionAccess((), (a, b), None))
    assert token_names() == {"GH_TOKEN_I1_0", "GH_TOKEN_I2_0"}
    assert "vcrd_copilot" not in credentials
    assert ("DELETE", "/v1/vaults/vlt_1/credentials/vcrd_alias") in writes
    assert ("DELETE", "/v1/vaults/vlt_1/credentials/vcrd_copilot") in writes


async def test_app_vault_contraction_stays_within_fifteen_credentials() -> None:
    from daimon.core.github_app_session import AppSessionAccess, AppToken, add_app_credentials

    credentials: dict[str, dict[str, Any]] = {
        f"vcrd_{name}": {
            "id": f"vcrd_{name}",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": name},
        }
        for name in [*(f"GH_TOKEN_I{i}_0" for i in range(1, 13)), "OTHER_1", "OTHER_2", "OTHER_3"]
    }
    writes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        collection = "/v1/vaults/vlt_1/credentials"
        if req.method == "GET" and req.url.path == collection:
            return httpx.Response(200, json={"data": list(credentials.values()), "has_more": False})
        if req.method == "POST" and req.url.path == collection:
            assert len(credentials) < 15
            auth = json.loads(req.content)["auth"]
            name = auth.get("secret_name", "copilot")
            credential_id = f"vcrd_{name}"
            credentials[credential_id] = {
                "id": credential_id,
                "type": "credential",
                "vault_id": "vlt_1",
                "auth": auth,
            }
            writes.append(f"create:{name}")
            return httpx.Response(200, json=credentials[credential_id])
        credential_id = req.url.path.removeprefix(f"{collection}/")
        if req.method == "DELETE":
            del credentials[credential_id]
            writes.append(f"delete:{credential_id}")
            return httpx.Response(204)
        raise AssertionError(f"unexpected call: {req.method} {req.url.path}")

    client = _make_client(httpx.MockTransport(handler))
    token = AppToken(uuid.uuid4(), "token", 1, (101,), "write", "GH_TOKEN_I1_0")
    await add_app_credentials(
        client,
        vault_id="vlt_1",
        access=AppSessionAccess((), (token,), token.token),
    )
    assert all(write.startswith("delete:") for write in writes[:12])
    assert len(credentials) == 5
    assert {credential["auth"].get("secret_name") for credential in credentials.values()} == {
        "OTHER_1",
        "OTHER_2",
        "OTHER_3",
        "GH_TOKEN",
        None,
    }


async def test_app_vault_removes_alias_and_copilot_before_chunk_growth() -> None:
    from daimon.core.github_app_session import AppSessionAccess, AppToken, add_app_credentials
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL

    credentials: dict[str, dict[str, object]] = {
        f"vcrd_{name}": {
            "id": f"vcrd_{name}",
            "type": "credential",
            "vault_id": "vlt_1",
            "auth": {"type": "environment_variable", "secret_name": name},
        }
        for name in [*(f"GH_TOKEN_I{i}_0" for i in range(1, 13)), "GH_TOKEN", "OTHER"]
    }
    credentials["vcrd_copilot"] = {
        "id": "vcrd_copilot",
        "type": "credential",
        "vault_id": "vlt_1",
        "auth": {"type": "static_bearer", "mcp_server_url": GITHUB_COPILOT_MCP_URL},
    }
    writes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        collection = "/v1/vaults/vlt_1/credentials"
        if req.method == "GET" and req.url.path == collection:
            return httpx.Response(200, json={"data": list(credentials.values()), "has_more": False})
        if req.method == "POST" and req.url.path == collection:
            assert len(credentials) < 15
            name = json.loads(req.content)["auth"]["secret_name"]
            credential_id = f"vcrd_{name}"
            credentials[credential_id] = {
                "id": credential_id,
                "type": "credential",
                "vault_id": "vlt_1",
                "auth": {"type": "environment_variable", "secret_name": name},
            }
            writes.append(f"create:{name}")
            return httpx.Response(200, json=credentials[credential_id])
        credential_id = req.url.path.removeprefix(f"{collection}/")
        if req.method == "DELETE":
            del credentials[credential_id]
            writes.append(f"delete:{credential_id}")
            return httpx.Response(204)
        if req.method == "POST":
            return httpx.Response(200, json=credentials[credential_id])
        raise AssertionError(f"unexpected call: {req.method} {req.url.path}")

    tokens = tuple(
        AppToken(
            uuid.uuid4(),
            f"token-{i}-{chunk}",
            i,
            (i + chunk * 100,),
            "write",
            f"GH_TOKEN_I{i}_{chunk}",
        )
        for i in range(1, 13)
        for chunk in (range(2) if i <= 2 else range(1))
    )
    client = _make_client(httpx.MockTransport(handler))
    await add_app_credentials(
        client,
        vault_id="vlt_1",
        access=AppSessionAccess((), tokens, None, multi_installation=True),
    )
    assert writes[:2] == ["delete:vcrd_GH_TOKEN", "delete:vcrd_copilot"]
    assert len(credentials) == 15
    assert "vcrd_GH_TOKEN" not in credentials and "vcrd_copilot" not in credentials


async def test_router_bearer_replaces_any_earlier_credential_at_the_router_url() -> None:
    """A routed session's bearer sits at the exact router URL its `github` server
    is re-pointed at; the Copilot slot and other servers are left alone."""
    from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL, github_router_url
    from daimon.core.mcp_vault import add_github_router_credential
    from mux.contracts.ids import Scope

    router_url = github_router_url("https://daimon.example.com/mcp")
    writes: list[tuple[str, str, dict[str, object] | None]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.method == "GET":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": credential_id,
                            "type": "credential",
                            "vault_id": "vlt_app",
                            "auth": {"type": "static_bearer", "mcp_server_url": url},
                        }
                        for credential_id, url in (
                            ("vcrd_copilot", GITHUB_COPILOT_MCP_URL),
                            ("vcrd_stale", router_url + "/"),
                        )
                    ],
                    "has_more": False,
                },
            )
        writes.append((req.method, req.url.path, json.loads(req.content) if req.content else None))
        if req.method == "DELETE":
            return httpx.Response(204)
        return httpx.Response(
            200,
            json={
                "id": "vcrd_router",
                "type": "credential",
                "vault_id": "vlt_app",
                "auth": {"type": "static_bearer", "mcp_server_url": router_url},
            },
        )

    await add_github_router_credential(
        _make_client(httpx.MockTransport(handler)),
        vault_id="vlt_app",
        router_url=router_url,
        bearer="router-bearer",
        scope=Scope.legacy_host_authorized(call_site="test"),
    )
    assert writes == [
        ("DELETE", "/v1/vaults/vlt_app/credentials/vcrd_stale", None),
        (
            "POST",
            "/v1/vaults/vlt_app/credentials",
            {
                "auth": {
                    "type": "static_bearer",
                    "mcp_server_url": "https://daimon.example.com/github/mcp",
                    "token": "router-bearer",
                },
                "metadata": {SOURCE_METADATA_KEY: GITHUB_SOURCE},
            },
        ),
    ]
