"""An operator token swaps itself for a fresh one near its expiry.

Operator-only: the `token:renew` scope is hidden from every other caller (`server.py`),
and the middleware already refuses a revoked or expired token and an account that is no
longer an admin, so a renewal stops when the admin stops. Renewal, revocation and scope
changes of a token and its renewals take one lock (`lock_operator_token_family`). When a
token may renew, and how long the new one lives, is `daimon.core.operator_tokens`'s; the rows are
`daimon.core.stores.mcp_tokens`'s.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import structlog
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import (
    _auth,  # pyright: ignore[reportPrivateUsage]
    _require_admin,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._scopes import require_operator_scope, scope_tags
from daimon.core.mcp_auth import mint_operator_mcp_token, token_jti
from daimon.core.operator_tokens import (
    parse_operator_scopes,
    renewal_refusal,
    renewed_lifetime,
)
from daimon.core.stores import privacy_session_deletes as privacy_deletes_store
from daimon.core.stores.mcp_tokens import lock_mcp_token, revoke_family_except
from daimon.core.stores.security_audit import append_event
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel

log = structlog.get_logger(__name__)

_NOTHING = "Nothing changed."


class RenewedOperatorToken(BaseModel):
    token: str
    """Shown once: only its id is stored."""
    jti: str
    """The new token's id, as `daimon mcp list-tokens` shows it."""
    expires_at: str
    """ISO 8601, with a time zone."""


async def _renew(runtime: McpRuntime, ctx: Context) -> RenewedOperatorToken:
    auth = await _auth(ctx)
    require_operator_scope(auth, "token:renew")
    _require_admin(auth)
    if auth.token_jti is None:
        raise ToolError("internal: operator identity without a token id")
    secret = runtime.settings.mcp.jwt_secret
    if secret is None:
        raise ToolError(f"This server cannot sign tokens. {_NOTHING}")
    now = datetime.now(UTC)
    async with runtime.session_factory.begin() as session:
        # Account deletion takes this lock, then the account row, then deletes the
        # tokens; taking it first here keeps the token lock and the successor's
        # account key-share in the same order, so the two cannot deadlock.
        await privacy_deletes_store.lock_account(session, account_id=auth.account_id)
        old = await lock_mcp_token(session, jti=auth.token_jti)
        if old is None:
            raise ToolError(f"This operator token is no longer registered. {_NOTHING}")
        refusal = renewal_refusal(
            scopes=old.scopes,
            expires_at=old.expires_at,
            revoked_at=old.revoked_at,
            now=now,
        )
        if refusal is not None:
            raise ToolError(f"{refusal} {_NOTHING}")
        assert old.expires_at is not None, "renewal_refusal refuses a token without an expiry"
        lifetime = renewed_lifetime(old.created_at, old.expires_at)
        root = old.renewal_root or old.jti
        earlier = await revoke_family_except(session, root=root, keep=old.jti, now=now)
        token = await mint_operator_mcp_token(
            session,
            account_id=old.account_id,
            tenant_id=old.tenant_id,
            scopes=parse_operator_scopes(old.scopes),
            label=old.label,
            secret=secret.get_secret_value().encode(),
            now=now,
            ttl_days=lifetime.days,
            renewal_root=root,
        )
        new_jti = token_jti(token)
        revoked = ", ".join(str(row.jti) for row in earlier) or "none"
        await append_event(
            session,
            tenant_id=old.tenant_id,
            account_id=old.account_id,
            agent_id=None,
            platform=auth.platform,
            platform_user_id=None,
            tool_name="mcp/renew_operator_token",
            operation=None,
            outcome="allowed",
            reason=f"token_renewed new_jti={new_jti} revoked_family_tokens={revoked}",
            token_kind="operator",
            token_jti=old.jti,
        )
    expires_at = now + timedelta(days=lifetime.days)
    log.info("operator_token.renewed", old_jti=str(old.jti), new_jti=str(new_jti))
    return RenewedOperatorToken(token=token, jti=str(new_jti), expires_at=expires_at.isoformat())


def register_operator_token_renew_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags=scope_tags("token:renew"))
    async def renew_operator_token(ctx: Context) -> RenewedOperatorToken:  # pyright: ignore[reportUnusedFunction]
        """Swap the API token you are calling with for a fresh one with the same permissions
        and lifetime, so an unattended integration keeps running past its expiry. Needs an
        API token with the token:renew permission.

        Call it when fewer than 30 days remain; earlier calls are refused with the date
        from which it works. Store the returned ``token`` right away, then use it instead of
        the old one: it is shown only once. The old token keeps working until its own
        expiry, so if storing the new one fails you can call this again with the old token.
        Each call revokes every other token that came from the same original token, so at
        most the token you call with and its new one are live. Revoking or narrowing either
        applies to both. Renewal stops when the admin the token acts for is no longer an
        admin, or when the token is revoked or loses the permission. The result has ``token``,
        ``jti`` (the new token's id) and ``expires_at`` (ISO 8601).
        """
        return await _renew(runtime, ctx)


__all__ = ["register_operator_token_renew_tools"]
