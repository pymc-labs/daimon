"""A person's MCP sign-ins as they are stored: the finished flow, Daimon's token, the vault copy."""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from functools import partial

import httpx
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores import connector_tokens, credential_requests, mcp_oauth_flows
from daimon.testing.sim.vaults import Vaults
from daimon.testing.stored_rows import mark_flow_completed
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession

SIGN_IN_URL = "https://mcp.example.com/mcp"


class SignInVaults(Vaults):
    """The simulated vaults, holding people's sign-ins.

    While `refusing`, every vault call answers `refusal` (a status, or None for a timeout), and
    while `refusing_deletes`, every delete; a call about a vault in `refused` always does."""

    def __init__(self, router: MARouter | None = None) -> None:
        super().__init__()
        self.refusing = self.refusing_deletes = False
        self.refused: set[str] = set()
        self.refusal: int | None = 403
        self.calls = 0
        self.router = router or MARouter()
        for method, path, handler in self.routes():
            self.router.add(method, path, partial(self._serve, handler))

    def client(self) -> AsyncAnthropic:
        return build_fake_anthropic(self.router.dispatch).copy(max_retries=0)

    def hold(
        self,
        account_id: uuid.UUID,
        agent_id: uuid.UUID,
        url: str = SIGN_IN_URL,
        *,
        kind: str = "mcp_oauth",
        suffix: str = "",
        metadata: dict[str, str] | None = None,
    ) -> str:
        """Keep a credential in the person's vault for the agent; its id."""
        name = f"daimon-mcp:{account_id}:{agent_id}{suffix}"
        vault = next((v for v in self.vaults.values() if v["display_name"] == name), None)
        if vault is None:
            vault = self.add_vault({"display_name": name})
        fields = {"auth": {"type": kind, "mcp_server_url": url}, "metadata": metadata or {}}
        return self.add_credential(vault["id"], fields)["id"]

    def _serve(
        self,
        handler: Callable[[httpx.Request, re.Match[str]], httpx.Response],
        request: httpx.Request,
        match: re.Match[str],
    ) -> httpx.Response:
        self.calls += 1
        refusing = self.refusing or (self.refusing_deletes and request.method == "DELETE")
        if not refusing and self.refused.isdisjoint(match.groups()):
            return handler(request, match)
        if self.refusal is None:
            raise httpx.ReadTimeout("synthetic", request=request)
        # synthetic: any refusal will do; the header stops the SDK's own waits and retries
        error = {"type": "api_error", "message": "no"}
        return httpx.Response(
            self.refusal,
            headers={"x-should-retry": "false"},
            json={"type": "error", "error": error},
        )


async def record_sign_in(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    url: str = SIGN_IN_URL,
    finished: bool = True,
) -> None:
    """The handshake's record, with the finished mark unless `finished` is False."""
    now = datetime.now(UTC)
    request = await credential_requests.create_credential_request(
        session,
        token=uuid.uuid4().hex,
        kind="mcp_oauth",
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        target="docs",
        mcp_server_url=url,
        requester_platform_user_id=str(account_id),
        channel_id="chan-1",
        expires_at=now + timedelta(minutes=30),
        idempotency_key=uuid.uuid4(),
        target_ma_agent_id="ag_test",
        target_name="daimon",
        requested_work=None,
    )
    flow = await mcp_oauth_flows.create_flow(
        session,
        state=uuid.uuid4().hex,
        request_token=request.token,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        server_name="docs",
        mcp_server_url=url,
        redirect_uri="https://daimon.example/oauth/mcp/callback",
        code_verifier="verifier",
        expires_at=now + timedelta(minutes=10),
    )
    await mcp_oauth_flows.consume_flow(session, state=flow.state, now=now)
    if finished:
        await mark_flow_completed(session, state=flow.state, now=now)


async def store_token(
    session: AsyncSession,
    fernet: MultiFernet,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID | None,
    agent_id: uuid.UUID,
    url: str = SIGN_IN_URL,
    access: str = "own-at",
    expires_in: timedelta = timedelta(hours=8),
    now: datetime | None = None,
) -> uuid.UUID:
    """Daimon's own copy of a sign-in; its row id."""
    now = now or datetime.now(UTC)
    row = await connector_tokens.upsert_connector_token(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=agent_id,
        server_url=url,
        access_token_encrypted=encrypt_token(fernet, access),
        refresh_token_encrypted=encrypt_token(fernet, "rt"),
        token_endpoint="https://auth.example.com/token",
        client_id="cid",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        scope="read",
        resource=url,
        expires_at=now + expires_in,
        refresh_owner="daimon",
        now=now,
    )
    return row.id
