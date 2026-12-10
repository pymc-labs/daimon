"""What a Server history call's read decision takes from its identity, and what it reads again.

The identity middleware builds the call's `AuthIdentity` once, when the call arrives, from the
signed credential and from stored rows. A read of copied history, an add-on's read, a rename
and an undo decide who may read which content at their open and again at their release, by
the same code (`caller_of`). For that decision the identity's signed claims stand for the
whole call, and so do the stored facts no code changes once their row is written. Each
stored fact it consumes that can change while a call runs is read again by `read_again`, at
every build: a person marked as another organisation's during a read is refused at its
release. A fact the fresh read cannot find (the account gone) refuses. `IDENTITY_FIELDS`
classifies every field, with the reason (`test_every_identity_field_is_classified`).

Whether this caller may use this tool at all is decided once, by the doors a call passes
before the tool runs, as for every tool on the server: the key's standing, the operator's
deny list, the agent's tool rules, the host gate and its approval card, a workflow step, the
agent's tools and an operator's scopes. None of it is run again at a release: that would use
up or refuse an approved card, could post a second card, and counts against limits. `DOORS`
classifies every door the server registers (`test_every_door_is_classified`). An admitted
call answers only if its last check began before its one deadline (`DemoPorts.read_deadline_s`,
`call_deadline_s`), so a door's decision is stale for at most that long.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Final, Literal

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.stores.accounts import get_account_with_tenant

__all__ = ["DOORS", "IDENTITY_FIELDS", "READ_AGAIN", "Door", "IdentityField", "read_again"]

type Kind = Literal["claim", "stored, immutable", "stored, read again", "not used by a read"]


@dataclass(frozen=True, slots=True)
class IdentityField:
    """How a read decision treats one field of `AuthIdentity`: ``claim``, a signed claim it
    reuses; ``stored, immutable``, a stored fact no code changes once its row is written, which
    it reuses; ``stored, read again``, a stored fact that can change, which `read_again` reads
    on every build and a release case changes during a read (``release_input``, a name of
    ``daimon.data.store.RELEASE_INPUTS``); ``not used by a read``. ``why`` names the source
    and, for a stored fact, its writers."""

    kind: Kind
    why: str
    release_input: str | None = None


_SIGNED = "signed claim of the credential"
_TOOLSET = "the agent's tool set (`agent_daimon_tool_allowlist`), a door's decision"
_ADMIN = "an admin's standing; a read's subject is never an admin (`mcp_subject`)"
#: The token row's columns these fields copy never change. The `update(McpToken)` statements
#: write `revoked_at`, `issued_usd` and `scopes` (`stores/mcp_tokens.py`); an agent's rekey
#: moves `agent_id` to the agent's new id (`stores/agent_rekey.py`, `REKEYED`). None writes
#: `kind`, `channel_id` or `surface`.
_TOKEN_ROW = "`mcp_tokens`, written when the key is minted; no code updates"

IDENTITY_FIELDS: Final[Mapping[str, IdentityField]] = {
    "account_id": IdentityField(
        "claim", "the credential's signed subject; `read_again` refuses an account that is gone"
    ),
    "tenant_id": IdentityField(
        "stored, immutable",
        "`accounts.tenant_id`, set when the account is inserted; the only `update(Account)` "
        "writes `role` (`stores/accounts.py`); `read_again` checks it still matches",
    ),
    "role": IdentityField("not used by a read", f"`accounts.role`, changeable; {_ADMIN}"),
    "platform": IdentityField(
        "stored, immutable",
        "`tenants.platform`, set when its row is made; `update(Tenant)` writes only its "
        "archive, status, funding, `turn_cap`, `feature_revision` and `retired_at`",
    ),
    "external_id": IdentityField(
        "not used by a read",
        "`tenants.external_id`; a read takes the asker's from their account at each build "
        "(`_asked_from`)",
    ),
    "agent_id": IdentityField("claim", f"{_SIGNED}, matched to `mcp_tokens.agent_id` at the door"),
    "routine_id": IdentityField("claim", _SIGNED),
    "execution_id": IdentityField("claim", _SIGNED),
    "workflow_run_id": IdentityField("claim", _SIGNED),
    "chat_agent_id": IdentityField("claim", _SIGNED),
    "platform_user_id": IdentityField(
        "stored, read again",
        "`platform_principals.external_id` on `tenants.platform`: an erasure deletes the "
        "row (`delete_for_principal`) and a sign-in adds one (`create_platform_principal`)",
        release_input="platform_user",
    ),
    "signed_in_person": IdentityField(
        "not used by a read", "set by the hub's own sign-in; whether a chat can be told"
    ),
    "is_admin": IdentityField("not used by a read", _ADMIN),
    "is_platform_admin": IdentityField("not used by a read", _ADMIN),
    "verified_role_ids": IdentityField("not used by a read", _ADMIN),
    "hold": IdentityField("claim", f"{_SIGNED}, matched to the token row's channel at the door"),
    "audience_mode": IdentityField(
        "not used by a read",
        "never set by the door; the read's room rule reads main's audience hold itself",
    ),
    "foreign_home_id": IdentityField(
        "stored, read again",
        "`platform_principals.foreign_home_id`: `mark_principal_foreign` "
        "(`turn/admission.py`) marks a person as another organisation's while a call can run",
        release_input="foreign_mark",
    ),
    "slack_turn_context_id": IdentityField("claim", _SIGNED),
    "chat_session_id": IdentityField("claim", _SIGNED),
    "seal_ids": IdentityField("claim", _SIGNED),
    "is_chat_execution": IdentityField("stored, immutable", f"`kind` of {_TOKEN_ROW} it"),
    "token_kind": IdentityField("stored, immutable", f"`kind` of {_TOKEN_ROW} it"),
    "token_label": IdentityField(
        "not used by a read", "`mcp_tokens.label`; names the key to people"
    ),
    "token_jti": IdentityField("claim", f"{_SIGNED}; names the call's receipt"),
    "scopes": IdentityField(
        "not used by a read", "`mcp_tokens.scopes`, an operator's tools at the door"
    ),
    "bound_channel_id": IdentityField("stored, immutable", f"`channel_id` of {_TOKEN_ROW} it"),
    "anthropic_disabled": IdentityField("claim", _SIGNED),
    "no_confirmation_surface": IdentityField("stored, immutable", f"`surface` of {_TOKEN_ROW} it"),
    "confirmed_call_id": IdentityField("claim", f"{_SIGNED}; the door's approved card"),
    "requester_account_id": IdentityField("claim", _SIGNED),
    "host_builtins": IdentityField("claim", _SIGNED),
    "daimon_tools": IdentityField("not used by a read", _TOOLSET),
    "new_own_tools": IdentityField("not used by a read", _TOOLSET),
}

READ_AGAIN: Final[tuple[str, ...]] = tuple(
    name for name, field in IDENTITY_FIELDS.items() if field.kind == "stored, read again"
)
"""The identity's stored facts a read decision consumes that can change during a call."""


async def read_again(runtime: McpRuntime, auth: AuthIdentity) -> AuthIdentity | None:
    """``auth`` with each of its stored facts that can change (`READ_AGAIN`) as main holds it
    now, read in one statement from the credential's account, its workspace and its person on
    the workspace's platform; None when the account is gone or is another workspace's. The
    signed claims and the stored facts no code changes are ``auth``'s own."""
    async with runtime.session_factory() as session:
        row = await get_account_with_tenant(session, account_id=auth.account_id)
    if row is None or row.tenant_id != auth.tenant_id:
        return None
    return replace(auth, **{name: getattr(row, name) for name in READ_AGAIN})


@dataclass(frozen=True, slots=True)
class Door:
    """How a release treats one door a call passes before its tool runs: ``2``, decided once
    when the call arrives, ``why`` says what it decides; ``1``, decided at the open and again
    at the release by ``replays`` (a function's dotted path)."""

    kind: Literal[1, 2]
    why: str
    replays: str | None = None


_ADMITTED = "daimon.adapters.mcp.tools.addons.admitted"
_CALLER_OF = "daimon.adapters.mcp.tools.demo_workspace.caller_of"

DOORS: Final[Mapping[str, Door]] = {
    # The HTTP layer, outermost first.
    "RequestContextMiddleware": Door(2, "decides nothing: keeps the request in context"),
    "AuthenticationMiddleware": Door(2, "the credential is present and verified (the verifier)"),
    "AuthContextMiddleware": Door(2, "decides nothing: carries the verified credential"),
    "StripSessionIdMiddleware": Door(2, "decides nothing: keeps visibility per request"),
    "RequireAuthMiddleware": Door(2, "refuses a request with no verified credential"),
    "DaimonJWTVerifier": Door(
        2,
        "the key's standing: signature, expiry, registry row, revocation, binding and owner; "
        "the stored facts it copies are classified field by field (`IDENTITY_FIELDS`)",
    ),
    # The MCP middleware, outermost first.
    "DereferenceRefsMiddleware": Door(2, "decides nothing: lists schemas without references"),
    "NotOfferedMiddleware": Door(2, "decides nothing: words a refusal below as not offered"),
    "IdentityMiddleware": Door(
        2,
        "the operator's deny list, the agent's tool rules, its tool set, the held allowlist, "
        "the host gate and its approval card, an operator's scopes and rate",
    ),
    "MaErrorMiddleware": Door(2, "decides nothing: words a Managed Agents error"),
    "CallOriginMiddleware": Door(
        2, "where the call's conversation started, for sealed settings; a read uses its own origin"
    ),
    "FamilyGateMiddleware": Door(
        1,
        "an add-on family offered here: Server history's switch, the file, the binding",
        _ADMITTED,
    ),
    "CapabilityGateMiddleware": Door(
        1,
        "Server history's switch where the call may run (an add-on's through `admitted`); its "
        "workflow step refusal is decided once, as the step's door",
        _CALLER_OF,
    ),
}
