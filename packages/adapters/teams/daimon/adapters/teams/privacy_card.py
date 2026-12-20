"""Pure Adaptive Card builders for the `privacy` panel. No I/O.

Buttons are `Action.Execute` carrying `{"action": VERB, "op": ...}`; the delete
confirmation also carries the account it was rendered for, and the typed name
arrives as the `confirm_name` input.
"""

from __future__ import annotations

import uuid

from daimon.adapters.teams.card_actions import button, error_text, heading, text_card, text_lines
from daimon.core.privacy import (
    PRIVACY_TITLE,
    RECEIVER_DELETE_RECEIPT,
    PurgePreview,
    cascade_lines,
    delete_scope_lines,
    privacy_lines,
    summary_line,
)
from daimon.core.purge import AccountPurgeResult
from microsoft_teams.cards import (
    Action,
    ActionSet,
    AdaptiveCard,
    CardElement,
    ExecuteAction,
    OpenUrlAction,
    TextBlock,
    TextInput,
)

VERB = "privacy"
CONFIRM_INPUT = "confirm_name"

_KEPT = (
    "📋 **What is intentionally kept elsewhere**",
    "Usage records are retained for service integrity and cannot be erased on request. "
    "Uploaded skill files stay in Managed Agents; shared agents may keep using them. "
    "The GitHub-side OAuth authorization stays on your GitHub account; revoke it at "
    "github.com/settings/applications.",
)


def back() -> ExecuteAction:
    return button(VERB, "Back", "refresh")


def no_data_card(bot: str) -> AdaptiveCard:
    return text_card("🔒 Privacy", f"You have no {bot} account.")


def _spaced(*lines: str) -> list[CardElement]:
    """Wrapped lines, each a blank line's gap below the one before."""
    return [TextBlock(text=line, wrap=True, spacing="Medium") for line in lines]


def panel_card(
    *,
    bot: str,
    policy_url: str,
    terms_url: str | None = None,
    delete_enabled: bool = True,
    microsoft_connected: bool = False,
    providers: tuple[str, ...] = (),
    monitored: bool = False,
) -> AdaptiveCard:
    """Who stores what, with Policy, Terms, Export and Delete; the detail is the policy's.

    Terms is left out until the operator sets a terms page.
    """
    actions: list[Action] = [OpenUrlAction(title="📄 Policy", url=policy_url)]
    if terms_url is not None:
        actions.append(OpenUrlAction(title="📜 Terms", url=terms_url))
    actions.append(button(VERB, "📤 Export", "export"))
    if microsoft_connected:
        actions.append(button(VERB, "🔌 Disconnect Microsoft", "disconnect_microsoft"))
    if delete_enabled:
        actions.append(button(VERB, "🗑 Delete…", "delete", style="destructive"))
    body: list[CardElement] = [
        heading(PRIVACY_TITLE),
        *_spaced(*privacy_lines(bot, providers, monitored=monitored)),
        ActionSet(actions=actions, spacing="Medium"),
    ]
    return AdaptiveCard(body=body, fallback_text="Privacy")


def export_card(preview: PurgePreview, *, bot: str) -> AdaptiveCard:
    return text_card(
        "📤 Privacy export (summary)",
        f"{bot} holds: {summary_line(preview)}",
        f"A full JSON export is not yet implemented. When ready, it will produce a download "
        f"of every row {bot} stores for your identity.",
        back=back(),
    )


def _will_happen(preview: PurgePreview) -> list[str]:
    return cascade_lines(preview, "teams", code="") or ["Nothing to delete."]


def confirm_card(
    preview: PurgePreview,
    *,
    account_id: uuid.UUID,
    name: str,
    bot: str = "daimon",
    error: str | None = None,
    providers: tuple[str, ...] = (),
    scope: tuple[str, ...] | None = None,
) -> AdaptiveCard:
    """What deleting removes and keeps, then a typed-name confirmation."""
    body: list[CardElement] = [heading("Confirm delete")]
    if error:
        body.append(error_text(error))
    if scope is None:
        scope = delete_scope_lines(bot, providers)
    body += _spaced(*scope)
    body += _spaced("⚡ **What will happen**")
    body += text_lines(*_will_happen(preview))
    body += _spaced(*_KEPT)
    body.append(TextInput(id=CONFIRM_INPUT, label=f"Type '{name}' to confirm", placeholder=name))
    delete = button(VERB, "Delete", "confirm_delete", style="destructive", account=str(account_id))
    body.append(ActionSet(actions=[delete, button(VERB, "Cancel", "refresh")]))
    return AdaptiveCard(body=body, fallback_text="Confirm delete")


def post_delete_card(result: AccountPurgeResult, *, bot: str) -> AdaptiveCard:
    """What the purge removed, plus the carve-outs that always apply."""
    db, sessions = result.db, result.sessions
    rows = (
        (db.platform_principals + db.cli_principals, "linked account(s) removed"),
        (db.routines, "routine(s) cancelled"),
        (db.principal_links, "link(s) between your accounts removed"),
        (db.user_configs, "saved setting(s) removed"),
        (db.user_skills, "synced skill(s) forgotten"),
        (db.github_user_links, "GitHub account(s) unlinked"),
        (db.microsoft_user_tokens, "Microsoft connection removed"),
        (db.accounts, "account removed"),
        (sessions.deleted, "conversation transcript(s) deleted from Anthropic"),
    )
    lines = [f"✓ {count} {label}" for count, label in rows if count > 0]
    if sessions.upstream_error:
        lines.append("We could not confirm deletion of all chat transcripts from Anthropic.")
        lines.append(f"Ask the person who runs {bot} to check and help remove them.")
    elif sessions.failed > 0:
        noun = "chat transcript" if sessions.failed == 1 else "chat transcripts"
        lines.append(f"We could not delete {sessions.failed} {noun} from Anthropic.")
        lines.append(f"You do not need to retry while {bot} keeps trying.")
    memory_warning = result.personal_memory_warning(bot)
    if memory_warning is not None:
        lines.append(memory_warning)
    if result.receiver_cleanup_queued:
        lines.append(RECEIVER_DELETE_RECEIPT)
    return text_card(
        "⚠ Deletion incomplete"
        if sessions.failed > 0 or sessions.upstream_error or memory_warning is not None
        else "✅ Account deleted",
        (
            f"Your {bot} account was deleted, but chat transcript deletion is incomplete."
            if sessions.failed > 0 or sessions.upstream_error
            else f"Your {bot} account has been deleted."
        ),
        *(
            []
            if sessions.failed > 0 or sessions.upstream_error
            else [f"You can start again by using {bot}."]
        ),
        *lines,
        _KEPT[1],
    )


def microsoft_disconnected_card() -> AdaptiveCard:
    return text_card(
        "🔌 Microsoft disconnected",
        "Daimon no longer holds your Microsoft sign-in, so it cannot reach your files, mail, "
        "calendar or notes. Ask it to connect Microsoft again any time.",
        back=back(),
    )
