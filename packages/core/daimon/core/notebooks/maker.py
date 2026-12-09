"""Who made a publication: one identity for the mint of its upload link and for its Undo.

A maker is a person the caller established, from one of three inputs: a turn a person started
(a chat person, or a web or CLI person), a person signed in to the MCP hub, or the person who
asked for a stored approval that was approved and is running now. A chat person is
`person_identity`; a web or CLI person, who has no chat user id, is the install-scoped key
`namespace_for` defines, with their account as the subject. A routine, an agent key or a coding
key is none of these: its publications are not journaled and it cannot undo one.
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
