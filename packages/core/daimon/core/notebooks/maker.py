"""One identity for a publication's maker, used by the mint of its upload link and by its Undo.

A chat person is `person_identity`; a web or CLI person, who has no chat user id, is the
install-scoped key `namespace_for` defines, with their account as the subject. Which callers
are people is decided where the call is read (`daimon.adapters.mcp.tools._maker`).
"""

from __future__ import annotations

from daimon.core.ids import (
    AccountId,
    IdentityRef,
    Platform,
    TenantId,
    namespace_for,
    person_identity,
)


def maker_identity(
    *,
    platform: Platform,
    tenant_id: TenantId,
    account_id: AccountId,
    workspace: str | None,
    platform_user_id: str | None,
) -> IdentityRef | None:
    """The maker for a person on `platform`, with their account's workspace id and user id
    there; None when no identity can be made from these."""
    match platform:
        case "discord" | "slack" | "teams":
            if not platform_user_id or (workspace is None and platform != "discord"):
                return None
            return person_identity(platform, workspace or "", platform_user_id)
        case "web" | "cli":
            return IdentityRef(
                platform, namespace_for(platform, install=tenant_id), str(account_id)
            )
