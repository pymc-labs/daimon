"""Post-delete and deleted-state container builders. No views attached.

No accent colour: the titles ("Account deleted", "Deletion incomplete") say
the state. Both are controls-less by construction (no ActionRows).
"""

from __future__ import annotations

from daimon.adapters.discord import layout
from daimon.core.privacy import RECEIVER_DELETE_RECEIPT
from daimon.core.purge import AccountPurgeResult

import discord


def build_post_delete_container(
    result: AccountPurgeResult, *, bot_display_name: str = "daimon"
) -> discord.ui.Container[discord.ui.LayoutView]:
    """V2 container shown after a successful purge. Controls-less."""
    rows: list[str] = []
    principals_total = result.db.platform_principals + result.db.cli_principals
    if principals_total > 0:
        rows.append(f"-# ✓ {principals_total} linked account(s) removed")
    if result.db.routines > 0:
        rows.append(f"-# ✓ {result.db.routines} routine(s) cancelled")
    if result.db.principal_links > 0:
        rows.append(f"-# ✓ {result.db.principal_links} link(s) between your accounts removed")
    if result.db.user_configs > 0:
        rows.append(f"-# ✓ {result.db.user_configs} saved setting(s) removed")
    if result.db.user_skills > 0:
        rows.append(f"-# ✓ {result.db.user_skills} synced skill(s) forgotten")
    if result.db.github_user_links > 0:
        rows.append(f"-# ✓ {result.db.github_user_links} GitHub account(s) unlinked")
    if result.db.mcp_tokens > 0:
        rows.append(f"-# ✓ {result.db.mcp_tokens} per-agent connection token(s) revoked")
    if result.db.accounts > 0:
        rows.append("-# ✓ Account removed")
    if result.sessions.deleted > 0:
        rows.append(
            f"-# ✓ {result.sessions.deleted} conversation transcript(s) deleted from Anthropic"
        )
    if result.sessions.upstream_error:
        rows.append("-# We could not confirm deletion of all chat transcripts from Anthropic.")
        rows.append(f"-# Ask the person who runs {bot_display_name} to check and help remove them.")
    elif result.sessions.failed > 0:
        count = result.sessions.failed
        noun = "chat transcript" if count == 1 else "chat transcripts"
        rows.append(f"-# We could not delete {count} {noun} from Anthropic.")
        rows.append(f"-# You do not need to retry while {bot_display_name} keeps trying.")
    memory_warning = result.personal_memory_warning(bot_display_name)
    if memory_warning is not None:
        rows.append(f"-# {memory_warning}")
    if result.receiver_cleanup_queued:
        rows.append(f"-# {RECEIVER_DELETE_RECEIPT}")
    # Carve-out disclosures — always shown (same three as cascade-preview).
    rows += [
        "",
        "-# Usage records are retained for service integrity and cannot be erased on request.",
        "-# Uploaded skill files stay in Managed Agents; shared agents may keep using them.",
        "-# The GitHub-side OAuth authorization stays on your GitHub account"
        " — revoke it at github.com/settings/applications.",
    ]
    # rows is never empty — the carve-out rows above are unconditional.
    checklist = "\n".join(rows)
    incomplete = result.sessions.failed > 0 or result.sessions.upstream_error
    if incomplete:
        title = "⚠ Deletion incomplete"
        subtext = (
            f"Your {bot_display_name} account was deleted, "
            "but chat transcript deletion is incomplete."
        )
    else:
        title = "⚠ Deletion incomplete" if memory_warning is not None else "✅ Account deleted"
        subtext = (
            f"Your {bot_display_name} account has been deleted.\n"
            f"-# You can start again by using {bot_display_name}."
        )
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container(
        layout.header(
            title,
            subtext=subtext,
        ),
        layout.hairline(),
        discord.ui.TextDisplay(checklist),
    )
    return container


def build_deleted_state_container(
    user_name: str, *, bot_display_name: str = "daimon"
) -> discord.ui.Container[discord.ui.LayoutView]:
    """V2 container shown when /privacy is re-run after delete or no data."""
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container(
        layout.header(
            "🔒 Privacy",
            subtext=f"for **{user_name}**",
        ),
        layout.hairline(),
        discord.ui.TextDisplay(f"You have no {bot_display_name} account."),
    )
    return container
