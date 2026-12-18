"""Executable record: a self-hosted reply gets the agent's working repo checked out, as a
Claude session mounts it, with an App token minted for that reply only.

`github_turn_router.open_turn_checkout` is the one rule: the repository and token come from
`prepare_app_access`, the code that builds a Managed Agents session's repository mount, and
`close_turn_router` revokes them at the reply's end (`selfhosted_host._with_checkout`).
Every chat, web, MCP and CLI reply is prepared by `prepare_selfhosted`, so one call covers
them all; the scheduler runs no self-hosted routine. GitHub's token API is faked.
"""

from __future__ import annotations

import json
import logging
import re
import uuid
from dataclasses import dataclass, field
from typing import Any

import httpx
import pytest
import structlog
from daimon.core import github_app_session
from daimon.core.config import GithubAppSettings
from daimon.core.github_app_session import prepare_app_access
from daimon.core.github_requester_access import PermissionCache
from daimon.core.github_turn_router import close_turn_router, open_turn_checkout
from daimon.core.stores import github_access, github_app_installations
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant, make_tenant_github_repo
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_CONFIG = GithubAppSettings(app_id="123", private_key=SecretStr("unused"))


@dataclass
class _FakeGitHub:
    """GitHub's installation-token endpoints: one distinct token per mint."""

    minted: dict[str, tuple[int, dict[str, Any]]] = field(default_factory=dict)
    revoked: set[str] = field(default_factory=set[str])

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE" and request.url.path == "/installation/token":
            self.revoked.add(request.headers["authorization"].removeprefix("Bearer "))
            return httpx.Response(204)
        match = re.fullmatch(r"/app/installations/([0-9]+)/access_tokens", request.url.path)
        assert match is not None, request.url.path
        token = f"ghs_{uuid.uuid4().hex}"
        self.minted[token] = (int(match.group(1)), json.loads(request.content))
        return httpx.Response(201, json={"token": token})


async def _seed(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    repos: tuple[tuple[int, int, str, bool], ...],
) -> uuid.UUID:
    async with sessions.begin() as session:
        tenant = await make_tenant(session, id=tenant_id, workspace_id=str(tenant_id))
        account = await make_account(session, tenant=tenant)
        for installation_id, repo_id, name, _ in repos:
            await make_tenant_github_repo(
                session,
                tenant_id=tenant_id,
                repo_id=repo_id,
                full_name=name,
                installation_id=installation_id,
            )
            await github_app_installations.upsert_github_app(
                session,
                installation_id=installation_id,
                account_id=installation_id,
                account_login=name.split("/")[0],
                account_type="Organization",
                repository_selection="selected",
                suspended_at=None,
            )
        for _, repo_id, _, working in repos:
            await github_access.stage_grant(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                repo_id=repo_id,
                baseline_access="write",
                ceiling_access="write",
                granted_by_account_id=None,
                is_working_repo=working,
            )
    return account.id


async def test_a_reply_checks_out_the_working_repo_as_a_claude_session_mounts_it(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sessions, fernet = committing_sessionmaker, make_fernet()
    monkeypatch.setattr(github_app_session, "build_app_jwt", lambda *_a, **_k: "jwt")
    tenant_id, other_tenant, agent_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    account_id = await _seed(
        sessions,
        tenant_id,
        agent_id,
        (
            (771, 101, "acme/app", True),
            (771, 102, "acme/infra", False),
            (772, 201, "client-org/product", False),
        ),
    )
    # The same agent id in another tenant, with its own working repo: never reached.
    await _seed(sessions, other_tenant, agent_id, ((773, 301, "other-tenant/secret", True),))

    claude = _FakeGitHub()
    async with httpx.AsyncClient(transport=httpx.MockTransport(claude.handler)) as client:
        session_access = await prepare_app_access(
            sessions,
            client,
            tenant_id=tenant_id,
            agent_id=agent_id,
            account_id=account_id,
            provisional_session_id="pending:claude-session",
            config=_CONFIG,
            fernet=fernet,
            cache=PermissionCache(),
        )
    [mount] = session_access.resources
    assert mount["type"] == "github_repository"

    reply, turn_id = _FakeGitHub(), uuid.uuid4()
    caplog.set_level(logging.DEBUG)
    with structlog.testing.capture_logs() as logs:
        async with httpx.AsyncClient(transport=httpx.MockTransport(reply.handler)) as client:
            [checkout] = await open_turn_checkout(
                sessions,
                client,
                tenant_id=tenant_id,
                agent_id=agent_id,
                account_id=account_id,
                turn_id=turn_id,
                config=_CONFIG,
                fernet=fernet,
            )
            assert (checkout.url, checkout.path) == (mount["url"], mount.get("mount_path"))
            assert checkout.path == "/workspace/acme/app"
            assert reply.minted[checkout.token] == claude.minted[mount["authorization_token"]], (
                "the reply's token has exactly the access a Claude session's checkout gets"
            )
            assert {installation for installation, _ in reply.minted.values()} == {771}, (
                "only the working repo's installation is minted"
            )
            assert all(
                301 not in body["repository_ids"]
                for _, body in [*claude.minted.values(), *reply.minted.values()]
            ), "another tenant's repository is never minted"

            await close_turn_router(sessions, client, turn_jti=turn_id, fernet=fernet)
    assert reply.revoked == set(reply.minted), "the reply's end revokes every token it minted"
    assert checkout.token not in repr(checkout) + repr(logs) + caplog.text

    # A tenant whose agent has no working repo checks out nothing and mints nothing.
    bare, empty = uuid.uuid4(), _FakeGitHub()
    await _seed(sessions, bare, agent_id, ((774, 401, "bare/lib", False),))
    async with httpx.AsyncClient(transport=httpx.MockTransport(empty.handler)) as client:
        assert not await open_turn_checkout(
            sessions,
            client,
            tenant_id=bare,
            agent_id=agent_id,
            account_id=account_id,
            turn_id=uuid.uuid4(),
            config=_CONFIG,
            fernet=fernet,
        )
    assert not empty.minted


async def test_a_checkout_with_nothing_to_clone_revokes_what_it_minted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Its caller closes only a non-empty checkout, so an empty one closes itself."""
    from types import SimpleNamespace

    from daimon.core import github_turn_router as router

    working = (SimpleNamespace(is_working_repo=True), SimpleNamespace(installation_id=771), None)
    revoked: list[str] = []

    async def view(*_a: Any, **_k: Any) -> Any:
        return ([working],)

    async def prepare(*_a: Any, **_k: Any) -> Any:
        return SimpleNamespace(resources=[], tokens=["minted"])

    async def finish(*_a: Any, **_k: Any) -> None:
        return None

    async def revoke(*_a: Any, session_id: str, **_k: Any) -> None:
        revoked.append(session_id)

    for name, value in (
        ("effective_app_grant_view", view),
        ("prepare_app_access", prepare),
        ("finish_app_delivery", finish),
        ("revoke_session_tokens", revoke),
    ):
        monkeypatch.setattr(router, name, value)
    turn_id = uuid.uuid4()
    no_io: Any = None
    assert not await open_turn_checkout(
        no_io,
        no_io,
        tenant_id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        turn_id=turn_id,
        config=_CONFIG,
        fernet=make_fernet(),
    )
    assert revoked == [router.turn_session_id(turn_id)]
