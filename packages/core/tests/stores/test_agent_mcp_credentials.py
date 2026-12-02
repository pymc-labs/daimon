"""Tests for the agent-scoped external MCP credential store."""

from __future__ import annotations

import ast
import datetime as dt
import json
import re
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from cryptography.fernet import Fernet
from daimon.core.agent_mcp_credentials import (
    METADATA_VERSION_KEY,
    ResolvedMcpCredential,
    mirror_credentials_into_vault,
    mirror_stored_credentials,
    resolve_agent_mcp_credentials,
    save_agent_mcp_credential,
    sync_agent_mcp_credentials,
)
from daimon.core.github_credentials import build_multifernet
from daimon.core.mcp_server_url import GITHUB_COPILOT_MCP_URL
from daimon.core.mcp_vault import chat_mcp_credential
from daimon.core.mux_backend import resource_scope
from daimon.core.stores import agent_mcp_credentials as cred_store
from daimon.core.stores import connector_tokens as connector_tokens_store
from daimon.core.stores.domain import AgentMcpCredentialRow
from daimon.testing.factories import make_account, make_tenant
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    list_response,
    not_found_response,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def test_upsert_credential_returns_pydantic_row(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()

    row = await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://example.com/mcp",
        encrypted_token=b"ciphertext",
    )

    assert isinstance(row, AgentMcpCredentialRow), "store should return Pydantic, not ORM"
    assert row.mcp_server_url == "https://example.com/mcp"
    assert row.encrypted_token == b"ciphertext"


async def test_upsert_credential_replaces_token_for_the_same_url(
    db_session: AsyncSession,
) -> None:
    """Re-entering a token for a server the agent already has must replace it,
    not accumulate rows MA would then race over."""
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()

    await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://example.com/mcp",
        encrypted_token=b"old",
    )
    await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://example.com/mcp",
        encrypted_token=b"new",
    )

    rows = await cred_store.list_credentials(db_session, tenant_id=tenant.id, agent_id=agent_id)
    assert len(rows) == 1, "one row per (tenant, agent, url)"
    assert rows[0].encrypted_token == b"new", "the newer token wins"


async def test_list_credentials_scopes_to_the_requested_agent(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    mine = uuid.uuid4()
    theirs = uuid.uuid4()

    await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=mine,
        mcp_server_url="https://mine.example.com/mcp",
        encrypted_token=b"a",
    )
    await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=theirs,
        mcp_server_url="https://theirs.example.com/mcp",
        encrypted_token=b"b",
    )

    rows = await cred_store.list_credentials(db_session, tenant_id=tenant.id, agent_id=mine)
    assert [r.mcp_server_url for r in rows] == ["https://mine.example.com/mcp"], (
        "another agent's credential must never leak into this agent's session"
    )


async def test_delete_credential_reports_whether_a_row_was_removed(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://example.com/mcp",
        encrypted_token=b"x",
    )

    assert (
        await cred_store.delete_credential(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            mcp_server_url="https://example.com/mcp",
        )
        is True
    ), "deleting an existing credential reports True"
    assert (
        await cred_store.delete_credential(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            mcp_server_url="https://example.com/mcp",
        )
        is False
    ), "deleting an absent credential is idempotent and reports False"


async def test_save_then_resolve_round_trips_the_plaintext_token(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The token is what MA needs; encryption must be transparent to callers."""
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    fernet = build_multifernet((Fernet.generate_key().decode(),))

    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://internal.example.com/mcp",
        plaintext_token="tok_secret",
    )

    resolved = await resolve_agent_mcp_credentials(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
    )

    assert len(resolved) == 1
    assert resolved[0].mcp_server_url == "https://internal.example.com/mcp"
    assert resolved[0].token == "tok_secret", "resolve must return the decrypted token"


async def test_resolve_returns_empty_for_an_agent_with_no_credentials(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Empty means 'no external MCP servers', never 'something broke'."""
    tenant = await make_tenant(db_session)
    fernet = build_multifernet((Fernet.generate_key().decode(),))

    resolved = await resolve_agent_mcp_credentials(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=uuid.uuid4(),
    )

    assert resolved == (), "no rows resolves to an empty tuple"


async def test_stored_token_is_not_recoverable_without_the_key(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The DB row must hold ciphertext — this table is the only place the token
    is readable, so a DB dump alone must not yield live MCP tokens."""
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    fernet = build_multifernet((Fernet.generate_key().decode(),))

    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://internal.example.com/mcp",
        plaintext_token="tok_secret",
    )

    rows = await cred_store.list_credentials(db_session, tenant_id=tenant.id, agent_id=agent_id)
    assert b"tok_secret" not in rows[0].encrypted_token, "token must be stored encrypted"


# --- mirror: create / rotate-in-place / skip ---------------------------------


def _vault_handler(
    *,
    creds: list[dict[str, Any]],
    created: list[dict[str, Any]],
    updated: list[tuple[str, dict[str, Any]]],
    deleted: list[str],
    conflict: bool = False,
) -> Callable[[httpx.Request], httpx.Response]:
    """Serves one vault's credential endpoints, recording every mutation.

    `conflict=True` answers every create with MA's 409 for a URL already held.
    """

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path.endswith("/credentials"):
            return httpx.Response(200, json={"data": creds, "has_more": False})
        if request.method == "POST" and request.url.path.endswith("/credentials"):
            body = json.loads(request.content)
            created.append(body)
            if conflict:
                return httpx.Response(
                    409,
                    json={
                        "type": "error",
                        "error": {
                            "type": "invalid_request_error",
                            "message": "A credential already exists for this MCP server URL.",
                        },
                    },
                )
            return httpx.Response(
                200,
                json={
                    "id": "vcrd_created",
                    "type": "credential",
                    "vault_id": "vlt_1",
                    "auth": {
                        "type": "static_bearer",
                        "mcp_server_url": body["auth"]["mcp_server_url"],
                    },
                    "metadata": body.get("metadata"),
                },
            )
        if request.method == "POST" and "/credentials/" in request.url.path:
            # The SDK issues an update as a POST to /credentials/{id}.
            body = json.loads(request.content)
            updated.append((request.url.path.rsplit("/", 1)[-1], body))
            return httpx.Response(
                200,
                json={
                    "id": request.url.path.rsplit("/", 1)[-1],
                    "type": "credential",
                    "vault_id": "vlt_1",
                    "auth": {"type": "static_bearer", "mcp_server_url": _URL},
                    "metadata": body.get("metadata"),
                },
            )
        if request.method == "DELETE":
            deleted.append(request.url.path.rsplit("/", 1)[-1])
            return httpx.Response(200, json={"id": "gone", "type": "credential"})
        raise AssertionError(f"unexpected call: {request.method} {request.url.path}")

    return _handler


_URL = "https://internal.example.com/mcp"


def _stored(*, token: str, version: str) -> tuple[ResolvedMcpCredential, ...]:
    return (ResolvedMcpCredential(mcp_server_url=_URL, token=token, version=version),)


async def test_mirror_creates_credential_when_the_vault_has_none_at_that_url() -> None:
    created: list[dict[str, Any]] = []
    updated: list[tuple[str, dict[str, Any]]] = []
    deleted: list[str] = []
    client = build_fake_anthropic(
        _vault_handler(creds=[], created=created, updated=updated, deleted=deleted)
    )

    await mirror_credentials_into_vault(
        client, vault_id="vlt_1", credentials=_stored(token="tok_1", version="v1")
    )

    assert len(created) == 1, "a caller with no credential gets one created"
    assert created[0]["auth"]["token"] == "tok_1"
    assert created[0]["metadata"] == {METADATA_VERSION_KEY: "v1"}, "creation stamps the version"
    assert updated == [] and deleted == []


async def test_mirror_updates_in_place_when_the_stored_token_was_rotated() -> None:
    """Rotation must reach a caller who is not the rotator — and must do it with
    an update, never a delete, since a concurrent turn may be using the vault."""
    created: list[dict[str, Any]] = []
    updated: list[tuple[str, dict[str, Any]]] = []
    deleted: list[str] = []
    client = build_fake_anthropic(
        _vault_handler(
            creds=[
                {
                    "id": "vcrd_old",
                    "type": "credential",
                    "vault_id": "vlt_1",
                    "auth": {"type": "static_bearer", "mcp_server_url": _URL},
                    "metadata": {METADATA_VERSION_KEY: "v1"},
                }
            ],
            created=created,
            updated=updated,
            deleted=deleted,
        )
    )

    await mirror_credentials_into_vault(
        client, vault_id="vlt_1", credentials=_stored(token="tok_2", version="v2")
    )

    assert len(updated) == 1, "a stale stamp must trigger exactly one update"
    credential_id, body = updated[0]
    assert credential_id == "vcrd_old", "the existing credential is updated, not a new one"
    assert body["auth"] == {"type": "static_bearer", "token": "tok_2"}, (
        "update body carries the token only — MA 400s on mcp_server_url"
    )
    assert body["metadata"] == {METADATA_VERSION_KEY: "v2"}, "the new version is stamped"
    assert deleted == [], "never delete: a concurrent turn may hold this credential"
    assert created == [], "no duplicate POST — MA 409s on the same URL anyway"


async def test_mirror_refreshes_an_unstamped_credential_once() -> None:
    """Credentials written before the stamp existed (or by the attach path) are
    of unknown vintage, so they get refreshed once and stamped — which self-heals
    a vault already holding a stale token."""
    created: list[dict[str, Any]] = []
    updated: list[tuple[str, dict[str, Any]]] = []
    deleted: list[str] = []
    client = build_fake_anthropic(
        _vault_handler(
            creds=[
                {
                    "id": "vcrd_unstamped",
                    "type": "credential",
                    "vault_id": "vlt_1",
                    "auth": {"type": "static_bearer", "mcp_server_url": _URL},
                    "metadata": None,
                }
            ],
            created=created,
            updated=updated,
            deleted=deleted,
        )
    )

    await mirror_credentials_into_vault(
        client, vault_id="vlt_1", credentials=_stored(token="tok_now", version="v9")
    )

    assert len(updated) == 1, "an unstamped credential is refreshed"
    assert updated[0][1]["metadata"] == {METADATA_VERSION_KEY: "v9"}


async def test_mirror_makes_no_call_when_the_stamp_is_already_current() -> None:
    """The steady state: every turn after the first must not touch MA."""
    created: list[dict[str, Any]] = []
    updated: list[tuple[str, dict[str, Any]]] = []
    deleted: list[str] = []
    client = build_fake_anthropic(
        _vault_handler(
            creds=[
                {
                    "id": "vcrd_current",
                    "type": "credential",
                    "vault_id": "vlt_1",
                    "auth": {"type": "static_bearer", "mcp_server_url": _URL},
                    "metadata": {METADATA_VERSION_KEY: "v5"},
                }
            ],
            created=created,
            updated=updated,
            deleted=deleted,
        )
    )

    await mirror_credentials_into_vault(
        client, vault_id="vlt_1", credentials=_stored(token="tok_5", version="v5")
    )

    assert created == [] and updated == [] and deleted == [], (
        "a matching stamp means the vault is already current"
    )


async def test_mirror_leaves_a_url_held_by_the_callers_own_oauth_grant_alone() -> None:
    """Staging, 2026-09-15: after one person connected Notion by OAuth, every turn
    failed with 409 because the mirror only saw static_bearer credentials and
    tried to create the agent's shared token next to their grant."""
    created: list[dict[str, Any]] = []
    updated: list[tuple[str, dict[str, Any]]] = []
    deleted: list[str] = []
    client = build_fake_anthropic(
        _vault_handler(
            creds=[
                {
                    "id": "vcrd_grant",
                    "type": "credential",
                    "vault_id": "vlt_1",
                    "auth": {"type": "mcp_oauth", "mcp_server_url": _URL + "/"},
                    "metadata": None,
                }
            ],
            created=created,
            updated=updated,
            deleted=deleted,
        )
    )

    await mirror_credentials_into_vault(
        client, vault_id="vlt_1", credentials=_stored(token="tok_shared", version="v9")
    )

    assert created == [] and updated == [] and deleted == [], (
        "the person's own sign-in outranks the shared token; nothing is written or removed"
    )


async def test_mirror_tolerates_a_409_from_a_concurrent_create() -> None:
    """Two turns for the same caller can both find the slot empty; the loser's
    409 means the credential exists, which is what the mirror wanted."""
    created: list[dict[str, Any]] = []
    client = build_fake_anthropic(
        _vault_handler(creds=[], created=created, updated=[], deleted=[], conflict=True)
    )

    await mirror_credentials_into_vault(
        client, vault_id="vlt_1", credentials=_stored(token="tok_1", version="v1")
    )

    # The SDK retries a 409 on its own before raising ConflictError, so the
    # fake sees more than one identical create; what matters is no exception.
    assert created and all(body == created[0] for body in created), (
        "the create was attempted and its 409 was not a failure"
    )


async def test_reused_session_refresh_succeeds_when_the_caller_holds_an_oauth_grant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The staging failure end to end: the agent keeps its shared static token
    row, the caller's vault holds an `mcp_oauth` grant at that URL, and the
    per-turn refresh (`RemirrorVaultCredentials` -> `sync_agent_mcp_credentials`)
    must complete without writing anything."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = uuid.uuid4()
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    notion = "https://mcp.notion.com/mcp"
    public_url = "https://mcp.example.com/mcp"
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url=notion,
        plaintext_token="ntn_rejected_long_ago",
    )

    async with db_session_factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db,
            account_id=account.id,
            agent_id=agent_id,
            jwt_secret=b"x" * 32,
            public_url=public_url,
            now=dt.datetime(2026, 9, 15, 14, 5, tzinfo=dt.UTC),
        )

    writes: list[str] = []
    router = MARouter()
    router.add(
        "GET",
        r"/v1/vaults",
        lambda _r, _m: list_response(
            [
                {
                    "id": "vlt_me",
                    "type": "vault",
                    "display_name": f"daimon-mcp:{account.id}:{agent_id}",
                    "metadata": None,
                    "archived_at": None,
                    "created_at": "2026-09-01T00:00:00Z",
                }
            ]
        ),
    )
    reads: list[str] = []

    def list_creds(_r: httpx.Request, _m: Any) -> httpx.Response:
        reads.append("list")
        return list_response(
            [
                {
                    "id": "vcrd_jwt",
                    "metadata": payload["metadata"],
                    "type": "vault_credential",
                    "vault_id": "vlt_me",
                    "auth": {"type": "static_bearer", "mcp_server_url": public_url},
                    "created_at": "2026-09-01T00:00:00Z",
                    "updated_at": "2026-09-01T00:00:00Z",
                    "archived_at": None,
                    "display_name": None,
                },
                {
                    "id": "vcrd_grant",
                    "type": "vault_credential",
                    "vault_id": "vlt_me",
                    "auth": {"type": "mcp_oauth", "mcp_server_url": notion},
                    "created_at": "2026-09-15T14:04:00Z",
                    "updated_at": "2026-09-15T14:04:00Z",
                    "archived_at": None,
                    "display_name": None,
                    "metadata": None,
                },
            ]
        )

    router.add("GET", r"/v1/vaults/vlt_me/credentials", list_creds)

    def refuse(req: httpx.Request, _m: Any) -> httpx.Response:
        writes.append(f"{req.method} {req.url.path}")
        return httpx.Response(409, json={"type": "error", "error": {"message": "exists"}})

    router.add("POST", r"/v1/vaults/vlt_me/credentials.*", refuse)
    router.add("DELETE", r"/v1/vaults/vlt_me/credentials/.*", refuse)

    await sync_agent_mcp_credentials(
        build_fake_anthropic(router.dispatch),
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
        account_id=account.id,
        jwt_secret=b"x" * 32,
        public_url=public_url,
        now=dt.datetime(2026, 9, 15, 14, 5, tzinfo=dt.UTC),
    )

    assert reads, "the refresh reached the mirror and read the vault"
    assert writes == [], f"the refresh must not touch the vault; it tried {writes}"


@pytest.mark.parametrize(
    "github_url",
    [
        GITHUB_COPILOT_MCP_URL,
        "https://api.githubcopilot.com/mcp/readonly",
        "https://api.githubcopilot.com/mcp/x/repos",
    ],
    ids=["mcp", "readonly", "toolset"],
)
async def test_a_vault_mounted_without_github_gets_no_github_credential(
    github_url: str,
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The room rule took GitHub: neither the agent's stored GitHub token nor the asker's own
    GitHub sign-in is copied, a GitHub credential already in the vault (one, or the router's)
    is deleted, and the asker's other connection and the agent's other token are copied."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = uuid.uuid4()
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    notion = "https://mcp.notion.com/mcp"
    linear = "https://mcp.linear.app/mcp"
    for url in (github_url, notion):
        await save_agent_mcp_credential(
            sessionmaker=db_session_factory,
            fernet=fernet,
            tenant_id=tenant.id,
            agent_id=agent_id,
            mcp_server_url=url,
            plaintext_token=f"stored {url}",
        )
    now = dt.datetime.now(dt.UTC)
    async with db_session_factory.begin() as db:
        for url in (github_url, linear):
            await connector_tokens_store.upsert_connector_token(
                db,
                tenant_id=tenant.id,
                account_id=account.id,
                agent_id=agent_id,
                server_url=url,
                access_token_encrypted=fernet.encrypt(b"personal"),
                refresh_token_encrypted=None,
                token_endpoint="https://auth.example.com/token",
                client_id="client",
                client_secret_encrypted=None,
                token_endpoint_auth_method="none",
                scope="read",
                resource=url,
                expires_at=now + dt.timedelta(days=1),
                refresh_owner="daimon",
                now=now,
            )

    def credential(id_: str, kind: str, url: str) -> dict[str, Any]:
        return {
            "id": id_,
            "type": "vault_credential",
            "vault_id": "vlt_me",
            "auth": {"type": kind, "mcp_server_url": url},
            "created_at": "2026-09-01T00:00:00Z",
            "updated_at": "2026-09-01T00:00:00Z",
            "archived_at": None,
            "display_name": None,
            "metadata": None,
        }

    writes: list[str] = []
    router = MARouter()
    router.add(
        "GET",
        r"/v1/vaults/vlt_me/credentials",
        lambda _r, _m: list_response(
            [
                credential("vcrd_github_grant", "mcp_oauth", github_url),
                credential("vcrd_router", "static_bearer", "https://mcp.example.com/github/mcp"),
            ]
        ),
    )

    def write(req: httpx.Request, _m: Any) -> httpx.Response:
        body = req.content.decode() if req.method == "POST" else ""
        writes.append(f"{req.method} {req.url.path} {body}")
        if req.method == "DELETE":
            return httpx.Response(200, json={"id": req.url.path.rsplit("/", 1)[-1]})
        return httpx.Response(200, json=credential("vcrd_new", "static_bearer", notion))

    router.add("POST", r"/v1/vaults/vlt_me/credentials.*", write)
    router.add("DELETE", r"/v1/vaults/vlt_me/credentials/.*", write)

    await mirror_stored_credentials(
        build_fake_anthropic(router.dispatch),
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
        lock_account_id=account.id,
        vault_id="vlt_me",
        scope=resource_scope(tenant_id=str(tenant.id), account_id=str(account.id)),
        exclude_github=True,
    )

    deleted = sorted(w.split()[1].rsplit("/", 1)[-1] for w in writes if w.startswith("DELETE"))
    created = [w for w in writes if w.startswith("POST")]
    assert deleted == ["vcrd_github_grant", "vcrd_router"]
    assert not any("github" in w for w in created), created
    assert any(notion in w for w in created) and any(linear in w for w in created), created


async def test_delete_credential_matches_a_row_stored_with_a_trailing_slash(
    db_session: AsyncSession,
) -> None:
    """The setup panel stored URLs as typed; detach strips the slash before asking."""
    tenant = await make_tenant(db_session)
    agent_id = uuid.uuid4()
    await cred_store.upsert_credential(
        db_session,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url="https://example.com/mcp/",
        encrypted_token=b"x",
    )

    assert (
        await cred_store.delete_credential(
            db_session,
            tenant_id=tenant.id,
            agent_id=agent_id,
            mcp_server_url="https://example.com/mcp",
        )
        is True
    ), "a slash-only difference must not leave the token row behind"
    assert not await cred_store.list_credentials(
        db_session, tenant_id=tenant.id, agent_id=agent_id
    ), "no token row is left for the mirror to keep pushing"


# --- sync: per-process vault id cache ------------------------------------------

_VaultKey = tuple[uuid.UUID, uuid.UUID, str]


def _vault_cache_router(
    *,
    display: str,
    chat_metadata: dict[str, Any],
    public_url: str,
    gone: set[str],
    calls: list[str],
) -> MARouter:
    """One live vault `vlt_me` holding the daimon credential; `gone` ids answer 404,
    and any other id is an archived vault."""
    router = MARouter()

    def vault(vault_id: str) -> dict[str, object]:
        return {
            "id": vault_id,
            "type": "vault",
            "display_name": display,
            "metadata": None,
            "archived_at": None if vault_id == "vlt_me" else "2026-09-10T00:00:00Z",
            "created_at": "2026-09-01T00:00:00Z",
        }

    def list_vaults(request: httpx.Request, _m: Any) -> httpx.Response:
        calls.append(f"GET {request.url.path}")
        return list_response([vault("vlt_me")])

    def retrieve_vault(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        calls.append(f"GET {request.url.path}")
        if match["vault"] in gone:
            return not_found_response("vault not found")
        return httpx.Response(200, json=vault(match["vault"]))

    def list_creds(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        calls.append(f"GET {request.url.path}")
        if match["vault"] in gone:
            return not_found_response("vault not found")
        jwt_credential = {
            "id": "vcrd_jwt",
            "metadata": chat_metadata,
            "type": "credential",
            "vault_id": match["vault"],
            "auth": {"type": "static_bearer", "mcp_server_url": public_url},
        }
        return list_response([jwt_credential])

    def create_cred(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        calls.append(f"POST {request.url.path}")
        body = json.loads(request.content)
        created = {
            "id": "vcrd_created",
            "type": "credential",
            "vault_id": match["vault"],
            "auth": {"type": "static_bearer", "mcp_server_url": body["auth"]["mcp_server_url"]},
            "metadata": body.get("metadata"),
        }
        return httpx.Response(200, json=created)

    router.add("GET", r"/v1/vaults", list_vaults)
    router.add("GET", r"/v1/vaults/(?P<vault>[^/]+)", retrieve_vault)
    router.add("GET", r"/v1/vaults/(?P<vault>[^/]+)/credentials", list_creds)
    router.add("POST", r"/v1/vaults/(?P<vault>[^/]+)/credentials", create_cred)
    return router


async def _sync_twice_with_vault_cache(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    cached_vault_id: str | None,
    gone: set[str],
) -> tuple[list[str], dict[_VaultKey, str], _VaultKey]:
    """Run two per-turn syncs sharing one cache; return calls, cache and key."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    agent_id = uuid.uuid4()
    public_url = "https://mcp.example.com/mcp"
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=agent_id,
        mcp_server_url=_URL,
        plaintext_token="tok_1",
    )
    key = (account.id, agent_id, public_url)
    vault_ids: dict[_VaultKey, str] = {} if cached_vault_id is None else {key: cached_vault_id}
    calls: list[str] = []
    async with db_session_factory() as db, db.begin():
        payload = await chat_mcp_credential(
            db,
            account_id=account.id,
            agent_id=agent_id,
            jwt_secret=b"x" * 32,
            public_url=public_url,
            now=dt.datetime(2026, 9, 15, tzinfo=dt.UTC),
        )
    router = _vault_cache_router(
        display=f"daimon-mcp:{account.id}:{agent_id}",
        chat_metadata=payload["metadata"],
        public_url=public_url,
        gone=gone,
        calls=calls,
    )
    for _ in range(2):
        await sync_agent_mcp_credentials(
            build_fake_anthropic(router.dispatch),
            sessionmaker=db_session_factory,
            fernet=fernet,
            tenant_id=tenant.id,
            agent_id=agent_id,
            account_id=account.id,
            jwt_secret=b"x" * 32,
            public_url=public_url,
            now=dt.datetime(2026, 9, 15, tzinfo=dt.UTC),
            vault_ids=vault_ids,
        )
    return calls, vault_ids, key


async def test_sync_lists_vaults_once_then_reuses_the_cached_vault(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A miss resolves and caches the vault; the next turn skips the vault walk."""
    calls, vault_ids, key = await _sync_twice_with_vault_cache(
        db_session, db_session_factory, cached_vault_id=None, gone=set()
    )

    assert calls.count("GET /v1/vaults") == 1, f"only the first turn walks the vaults: {calls}"
    assert calls.count("GET /v1/vaults/vlt_me") == 1, f"the hit checks the vault once: {calls}"
    assert vault_ids == {key: "vlt_me"}, "the miss must cache the resolved vault"
    assert calls.count("POST /v1/vaults/vlt_me/credentials") == 2, (
        f"both turns must still mirror into the vault: {calls}"
    )


@pytest.mark.parametrize("gone", [{"vlt_old"}, set()], ids=["deleted", "archived"])
async def test_sync_resolves_again_when_the_cached_vault_is_deleted_or_archived(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    gone: set[str],
) -> None:
    """A cached vault that is gone or archived is replaced before anything is mirrored."""
    calls, vault_ids, key = await _sync_twice_with_vault_cache(
        db_session, db_session_factory, cached_vault_id="vlt_old", gone=gone
    )

    assert calls.count("GET /v1/vaults/vlt_old") == 1, f"the stale vault is checked once: {calls}"
    assert not any("vlt_old/credentials" in call for call in calls), (
        f"nothing is mirrored into the stale vault: {calls}"
    )
    assert calls.count("GET /v1/vaults") == 1, f"recovery walks the vaults exactly once: {calls}"
    assert vault_ids == {key: "vlt_me"}, "the cache must now hold the live vault"
    assert calls.count("POST /v1/vaults/vlt_me/credentials") == 2, (
        f"both turns must land the credential in the live vault: {calls}"
    )


async def test_a_token_deleted_before_the_mirror_takes_the_lock_is_not_written_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The detach deletes the stored token, then each vault copy under the vault lock.

    A mirror that read the token before the delete must read again under that
    lock, or it writes the deleted token back (`forget_mirrored_mcp_token`).
    """
    from contextlib import asynccontextmanager

    from daimon.core import agent_mcp_credentials as module
    from daimon.core.agent_mcp_credentials import ResolvedMcpCredential
    from daimon.core.mcp_oauth import connector_tokens

    stored = [
        ResolvedMcpCredential(mcp_server_url="https://crm.example/mcp", token="t", version="1")
    ]
    mirrored: list[tuple[ResolvedMcpCredential, ...]] = []

    async def resolve(**_kwargs: Any) -> tuple[ResolvedMcpCredential, ...]:
        return tuple(stored)

    async def ensure(*_args: Any, **_kwargs: Any) -> str:
        stored.clear()  # the detach lands between the first read and the lock
        return "vlt_caller"

    @asynccontextmanager
    async def lock(*_args: Any, **_kwargs: Any):
        yield "the lock's own session"

    async def read_under_lock(session: Any, **_kwargs: Any) -> tuple[ResolvedMcpCredential, ...]:
        assert session == "the lock's own session", "read through another connection"
        return tuple(stored)

    async def mirror(_client: Any, *, credentials: Any, **_kwargs: Any) -> None:
        mirrored.append(tuple(credentials))

    monkeypatch.setattr(module, "resolve_agent_mcp_credentials", resolve)
    monkeypatch.setattr(module, "ensure_agent_mcp_vault", ensure)
    monkeypatch.setattr(module, "hold_agent_vault_lock", lock)
    monkeypatch.setattr(module, "_read_agent_mcp_credentials", read_under_lock)
    monkeypatch.setattr(module, "mirror_credentials_into_vault", mirror)
    # The caller's OAuth grants (none here) are refreshed and mirrored alongside.
    monkeypatch.setattr(connector_tokens, "refresh_due_grants", AsyncMock())
    monkeypatch.setattr(
        module.connector_tokens_store, "list_connector_tokens", AsyncMock(return_value=())
    )
    monkeypatch.setattr(module, "mirror_grants_into_vault", AsyncMock())

    await sync_agent_mcp_credentials(
        object(),  # type: ignore[arg-type]
        sessionmaker=object(),  # type: ignore[arg-type]
        fernet=object(),  # type: ignore[arg-type]
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        jwt_secret=b"s" * 32,
        public_url="https://mcp.example/mcp",
        now=dt.datetime(2026, 11, 6, tzinfo=dt.UTC),
    )

    assert mirrored == [()], "the deleted token was written back into the vault"


_PACKAGES = Path(__file__).resolve().parents[3]


def _calls_outside(callee: str, allowed: str, source: str) -> list[tuple[int, str | None]]:
    """(line, enclosing function) of each call to ``callee`` outside ``allowed``."""
    found: list[tuple[int, str | None]] = []
    tree = ast.parse(source)
    # `from ... import mirror_credentials_into_vault as other` calls it as `other`.
    names = {callee} | {
        alias.asname
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
        if alias.name == callee and alias.asname
    }

    def walk(node: ast.AST, function: str | None) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            function = node.name
        if isinstance(node, ast.Call):
            target = node.func
            name = target.id if isinstance(target, ast.Name) else getattr(target, "attr", None)
            if name in names and function != allowed:
                found.append((node.lineno, function))
        for child in ast.iter_child_nodes(node):
            walk(child, function)

    walk(tree, None)
    return found


def _calls_inside_the_vault_lock(source: str, function: str) -> set[str]:
    """Names called inside ``async with hold_agent_vault_lock(...)`` in ``function``."""
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.AsyncFunctionDef) and node.name == function:
            return {
                call.func.id if isinstance(call.func, ast.Name) else getattr(call.func, "attr", "")
                for block in ast.walk(node)
                if isinstance(block, ast.AsyncWith)
                and any(
                    isinstance(item.context_expr, ast.Call)
                    and getattr(item.context_expr.func, "id", None) == "hold_agent_vault_lock"
                    for item in block.items
                )
                for statement in block.body
                for call in ast.walk(statement)
                if isinstance(call, ast.Call)
            }
    return set()


def test_every_mirror_reads_the_tokens_under_the_vault_lock() -> None:
    """Rule contract: a copy of the agent's stored tokens or a person's grants into
    a vault reads them under the vault lock, through `mirror_stored_credentials`.

    `forget_mirrored_mcp_token` clears each copy under that lock after the
    stored token is deleted, so a writer that read the tokens first writes a
    removed token back. Found in `create_session` and both shared-vault paths
    after `sync_agent_mcp_credentials` alone was fixed.
    """
    sources = sorted(
        path
        for path in _PACKAGES.rglob("*.py")
        if "tests" not in path.relative_to(_PACKAGES).parts and "daimon" in path.parts
    )
    assert any(path.name == "sessions.py" for path in sources), "the walk found no source"
    offenders = {
        f"{path.relative_to(_PACKAGES)}:{line} in {function}"
        for path in sources
        for copy in ("mirror_credentials_into_vault", "mirror_grants_into_vault")
        for line, function in _calls_outside(
            copy, "mirror_stored_credentials", path.read_text(encoding="utf-8")
        )
    }
    assert offenders == set(), (
        "copy stored tokens into a vault through mirror_stored_credentials, "
        f"which reads them under the vault lock: {sorted(offenders)}"
    )
    helper = (_PACKAGES / "core/daimon/core/agent_mcp_credentials.py").read_text(encoding="utf-8")
    assert {
        "_read_agent_mcp_credentials",
        "mirror_credentials_into_vault",
        "list_connector_tokens",
        "mirror_grants_into_vault",
    } <= _calls_inside_the_vault_lock(helper, "mirror_stored_credentials"), (
        "mirror_stored_credentials must read the tokens and grants and copy them inside the lock"
    )


def test_the_mirror_contract_flags_a_mirror_outside_the_helper() -> None:
    source = (
        "async def create(client, creds):\n"
        "    await mirror_credentials_into_vault(client, vault_id='v', credentials=creds)\n"
        "async def mirror_stored_credentials(client, creds):\n"
        "    await agent_mcp_credentials.mirror_credentials_into_vault(client, credentials=creds)\n"
    )
    assert _calls_outside("mirror_credentials_into_vault", "mirror_stored_credentials", source) == [
        (2, "create")
    ]
    aliased = (
        "from daimon.core.agent_mcp_credentials import mirror_credentials_into_vault as copy\n"
        "async def create(client, creds):\n"
        "    await copy(client, credentials=creds)\n"
    )
    assert _calls_outside(
        "mirror_credentials_into_vault", "mirror_stored_credentials", aliased
    ) == [(3, "create")]
    read_first = (
        "async def mirror_stored_credentials(sm, client):\n"
        "    creds = await _read_agent_mcp_credentials(sm)\n"
        "    async with hold_agent_vault_lock(sm) as locked:\n"
        "        await mirror_credentials_into_vault(client, credentials=creds)\n"
    )
    assert "_read_agent_mcp_credentials" not in _calls_inside_the_vault_lock(
        read_first, "mirror_stored_credentials"
    )


async def test_a_reused_held_session_is_mirrored_into_the_vault_it_mounts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A held session mounts its hold's own vault, so the per-turn mirror writes there."""
    from daimon.core import agent_mcp_credentials as module
    from daimon.core.turn_hold import TurnHold

    hold = TurnHold("discord", "channel", True)
    asked: list[object] = []
    mirrored: list[str] = []

    async def ensure(*_: object, **kwargs: object) -> str:
        asked.append(kwargs.get("hold"))
        return "vlt_held" if kwargs.get("hold") == hold else "vlt_plain"

    async def mirror(*_: object, vault_id: str, **__: object) -> None:
        mirrored.append(vault_id)

    async def credentials(**_: object) -> tuple[object, ...]:
        return (object(),)

    monkeypatch.setattr(module, "ensure_agent_mcp_vault", ensure)
    monkeypatch.setattr(module, "mirror_stored_credentials", mirror)
    monkeypatch.setattr(module, "resolve_agent_mcp_credentials", credentials)
    account = uuid.uuid4()
    await sync_agent_mcp_credentials(
        build_fake_anthropic(MARouter().dispatch),
        sessionmaker=object(),  # type: ignore[arg-type]
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        account_id=account,
        jwt_secret=b"x" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 9, 15, tzinfo=dt.UTC),
        vault_ids={},
        hold=hold,
    )
    assert asked == [hold], f"the hold selects the vault, never the cache: {asked}"
    assert mirrored == ["vlt_held"], f"the mirror lands in the mounted vault: {mirrored}"


async def test_a_reused_session_with_nothing_stored_still_clears_the_vault_copies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Removing a person's only grant leaves no tokens, yet the mirror must still run."""
    from daimon.core import agent_mcp_credentials as module

    mirrored: list[str] = []

    async def ensure(*_: object, **__: object) -> str:
        return "vlt_me"

    async def mirror(*_: object, vault_id: str, **__: object) -> None:
        mirrored.append(vault_id)

    async def credentials(**_: object) -> tuple[object, ...]:
        return ()

    monkeypatch.setattr(module, "ensure_agent_mcp_vault", ensure)
    monkeypatch.setattr(module, "mirror_stored_credentials", mirror)
    monkeypatch.setattr(module, "resolve_agent_mcp_credentials", credentials)
    await sync_agent_mcp_credentials(
        build_fake_anthropic(MARouter().dispatch),
        sessionmaker=object(),  # type: ignore[arg-type]
        fernet=build_multifernet((Fernet.generate_key().decode(),)),
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        jwt_secret=b"x" * 32,
        public_url="https://mcp.example.com/mcp",
        now=dt.datetime(2026, 9, 15, tzinfo=dt.UTC),
        vault_ids={},
    )
    assert mirrored == ["vlt_me"], f"the mirror runs with no stored credentials: {mirrored}"
